# ===== TP1.py =====
import threading
import queue
import time
import os
import operator
import signal
from threading import Lock
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor

from config import *
from TP1_Recursos_20260310.resource_monitor_utils import *
from TP1_Recursos_20260310.resource_monitor_gui import ResourceMonitorGUI

# ================= CONFIGURAÇÕES DE ALERTA =================
ALERT_DIRECTION = {
    "ABOVE": operator.gt,
    "BELOW": operator.lt,
    "ABOVE_OR_EQUAL": operator.ge,
    "BELOW_OR_EQUAL": operator.le,
}

ALERT_CONFIG = {
    'CPU': {
        'threshold': CPU_THRESHOLD,
        'operator': ALERT_DIRECTION[CPU_ALERT_WHEN],
        'direction': CPU_ALERT_WHEN
    },
    'RAM': {
        'threshold': RAM_THRESHOLD,
        'operator': ALERT_DIRECTION[RAM_ALERT_WHEN],
        'direction': RAM_ALERT_WHEN
    },
    'DSK': {
        'threshold': DSK_THRESHOLD,
        'operator': ALERT_DIRECTION[DSK_ALERT_WHEN],
        'direction': DSK_ALERT_WHEN
    },
}

# ================= VARIÁVEIS GLOBAIS =================
RMG = None
resource_queue = queue.Queue(maxsize=QUEUE_MAX_SIZE)

stats_lock = Lock()
producer_lock = threading.RLock()
consumer_lock = threading.RLock()
shutdown_lock = threading.RLock()

consumer_stats = {}
is_shutting_down = False
shutdown_event = threading.Event()

auto_restart_producers = AUTO_RESTART_PRODUCERS
auto_restart_consumers = AUTO_RESTART_CONSUMERS

# ESTADO DOS PRODUTORES
producer_state = {
    'CPU': {
        'last_activity': datetime.now(),
        'active': True,
        'thread_id': None,
        'stop_event': threading.Event()
    },
    'RAM': {
        'last_activity': datetime.now(),
        'active': True,
        'thread_id': None,
        'stop_event': threading.Event()
    },
    'DISCO': {
        'last_activity': datetime.now(),
        'active': True,
        'thread_id': None,
        'stop_event': threading.Event()
    },
}

# BLOQUEIO TEMPORÁRIO DE RESTART
producer_restart_blocked = {
    'CPU': None,
    'RAM': None,
    'DISCO': None,
}

# ESTADO DOS CONSUMIDORES COM STOP_EVENT
consumer_state = {}

# Contador para IDs únicos de consumidores
consumer_id_counter = 0
consumer_id_lock = Lock()

# ESTADO DA THREAD DE ESTATÍSTICAS
stats_thread_state = {
    'active': False,
    'stop_event': threading.Event(),
    'thread': None
}
stats_thread_lock = Lock()

# INICIALIZAR LOGS
if LOG_TO_FILE:
    # Criar diretoria de logs se não existir
    os.makedirs(LOG_DIR, exist_ok=True)

    # Abrir ficheiros de log (append mode)
    log_producers = open(os.path.join(LOG_DIR, LOG_PRODUCERS), 'a')
    log_alerts = open(os.path.join(LOG_DIR, LOG_ALERTS), 'a')
    log_commands = open(os.path.join(LOG_DIR, LOG_COMMANDS), 'a')

    # Escrever header no arranque
    timestamp = datetime.now().strftime(LOG_FORMAT)
    log_producers.write(f"\n{'=' * 60}\n")
    log_producers.write(f" Arranque da aplicação: {timestamp}\n")
    log_producers.write(f"{'=' * 60}\n")
    log_producers.flush()

    log_alerts.write(f"\n{'=' * 60}\n")
    log_alerts.write(f" Arranque da aplicação: {timestamp}\n")
    log_alerts.write(f"{'=' * 60}\n")
    log_alerts.flush()

    log_commands.write(f"\n{'=' * 60}\n")
    log_commands.write(f" Arranque da aplicação: {timestamp}\n")
    log_commands.write(f"{'=' * 60}\n")
    log_commands.flush()
else:
    log_producers = None
    log_alerts = None
    log_commands = None


def get_next_consumer_id():
    # Gera ID único para novo consumidor
    global consumer_id_counter
    with consumer_id_lock:
        consumer_id_counter += 1
        return consumer_id_counter


producer_pool = None
consumer_pool = None

thread_stats = None
supervisor_thread = None


# ================= PRODUTORES =================

def produtor_cpu(id):
    with producer_lock:
        producer_state['CPU']['thread_id'] = id
        producer_state['CPU']['active'] = True
        producer_state['CPU']['stop_event'].clear()

    thread_name = threading.current_thread().name
    print(f"[{thread_name}] Produtor CPU iniciado")

    while not shutdown_event.is_set() and not producer_state['CPU']['stop_event'].is_set():
        try:
            uso = get_cpu_load()
            dado = {'tipo': 'CPU', 'valor': uso, 'timestamp': datetime.now()}
            resource_queue.put(dado, timeout=1)

            # LOG DA LEITURA DE DADOS
            if log_producers:
                timestamp = dado['timestamp'].strftime(LOG_FORMAT)
                log_producers.write(f"[{timestamp}] CPU: {uso:05.2f}%\n")
                log_producers.flush()  # escreve imediatamente

            with producer_lock:
                producer_state['CPU']['last_activity'] = datetime.now()

            time.sleep(PRODUCER_INTERVAL)

        except queue.Full:
            if shutdown_event.is_set():
                break
            continue
        except Exception as e:
            print(f"[{thread_name}] Erro: {e}")
            with producer_lock:
                producer_state['CPU']['active'] = False
            break

    print(f"[{thread_name}] Produtor CPU terminou (stop={producer_state['CPU']['stop_event'].is_set()})")


def produtor_ram(id):
    with producer_lock:
        producer_state['RAM']['thread_id'] = id
        producer_state['RAM']['active'] = True
        producer_state['RAM']['stop_event'].clear()

    thread_name = threading.current_thread().name
    print(f"[{thread_name}] Produtor RAM iniciado")

    while not shutdown_event.is_set() and not producer_state['RAM']['stop_event'].is_set():
        try:
            livre = get_free_ram_percentage()
            dado = {'tipo': 'RAM', 'valor': livre, 'timestamp': datetime.now()}
            resource_queue.put(dado, timeout=1)

            with producer_lock:
                producer_state['RAM']['last_activity'] = datetime.now()

            # LOG DA LEITURA DE DADOS
            if log_producers:
                timestamp = dado['timestamp'].strftime(LOG_FORMAT)
                log_producers.write(f"[{timestamp}] RAM: {livre:05.2f}%\n")
                log_producers.flush()  # escreve imediatamente

            time.sleep(PRODUCER_INTERVAL)

        except queue.Full:
            if shutdown_event.is_set():
                break
            continue
        except Exception as e:
            print(f"[{thread_name}] Erro: {e}")
            with producer_lock:
                producer_state['RAM']['active'] = False
            break

    print(f"[{thread_name}] Produtor RAM terminou (stop={producer_state['RAM']['stop_event'].is_set()})")


def produtor_disco(id):
    with producer_lock:
        producer_state['DISCO']['thread_id'] = id
        producer_state['DISCO']['active'] = True
        producer_state['DISCO']['stop_event'].clear()

    thread_name = threading.current_thread().name
    print(f"[{thread_name}] Produtor DSK iniciado")

    while not shutdown_event.is_set() and not producer_state['DISCO']['stop_event'].is_set():
        try:
            livre = get_available_disk_percentage()
            dado = {'tipo': 'DSK', 'valor': livre, 'timestamp': datetime.now()}
            resource_queue.put(dado, timeout=1)

            # LOG DA LEITURA DE DADOS
            if log_producers:
                timestamp = dado['timestamp'].strftime(LOG_FORMAT)
                log_producers.write(f"[{timestamp}] DSK: {livre:05.2f}%\n")
                log_producers.flush()  # escreve imediatamente

            with producer_lock:
                producer_state['DISCO']['last_activity'] = datetime.now()

            time.sleep(PRODUCER_INTERVAL)

        except queue.Full:
            if shutdown_event.is_set():
                break
            continue
        except Exception as e:
            print(f"[{thread_name}] Erro: {e}")
            with producer_lock:
                producer_state['DISCO']['active'] = False
            break

    print(f"[{thread_name}] Produtor DISCO terminou (stop={producer_state['DISCO']['stop_event'].is_set()})")


# ================= CONSUMIDORES =================

def consumidor(id):
    # Cria stop event individual
    stop_event = threading.Event()

    with consumer_lock:
        consumer_state[id] = {
            'last_activity': datetime.now(),
            'active': True,
            'processados': 0,
            'alertas': 0,
            'stop_event': stop_event,
            'removed_manually': False
        }

    with stats_lock:
        consumer_stats[f"Consumidor-{id}"] = {
            'processados': 0,
            'alertas': 0,
            'ultima_atividade': '--:--:--'
        }

    thread_name = threading.current_thread().name
    print(f"[{thread_name}] Consumidor-{id} iniciado")

    while not shutdown_event.is_set() and not stop_event.is_set():
        try:
            dado = resource_queue.get(timeout=QUEUE_TIMEOUT)

            tipo = dado['tipo']
            valor = dado['valor']

            RMG.add_value(tipo, valor)

            with consumer_lock:
                consumer_state[id]['last_activity'] = datetime.now()
                consumer_state[id]['processados'] += 1

            with stats_lock:
                consumer_stats[f"Consumidor-{id}"]['processados'] += 1
                consumer_stats[f"Consumidor-{id}"]['ultima_atividade'] = datetime.now().strftime("%H:%M:%S")

            config = ALERT_CONFIG[tipo]
            if config['operator'](valor, config['threshold']):
                direction = config['direction']
                msg = f"{tipo}: {valor:05.2f}% ({direction}: {config['threshold']}) | CONSUMER {id}"
                RMG.add_alert(msg)

                with consumer_lock:
                    consumer_state[id]['alertas'] += 1

                with stats_lock:
                    consumer_stats[f"Consumidor-{id}"]['alertas'] += 1

            resource_queue.task_done()

        except queue.Empty:
            continue
        except Exception as e:
            print(f"[{thread_name}] Erro: {e}")
            with consumer_lock:
                consumer_state[id]['active'] = False
            break

    print(f"[{thread_name}] Consumidor-{id} terminou (stop={stop_event.is_set()})")


# ==================== THREAD DE ESTATÍSTICAS ====================

def atualizar_estatisticas():
    thread_name = threading.current_thread().name

    # REGISTAR THREAD COMO ATIVA
    with stats_thread_lock:
        stats_thread_state['active'] = True
        stats_thread_state['stop_event'].clear()

    print(f"[{thread_name}] Iniciada")

    while not shutdown_event.is_set() and not stats_thread_state['stop_event'].is_set():
        try:
            time.sleep(STATS_UPDATE_INTERVAL)

            stats_copy = {}

            with consumer_lock:
                consumidores_ativos = sum(1 for e in consumer_state.values() if e['active'])
                consumidores_total = len(consumer_state)

                stats_copy['__INFO__'] = {
                    'consumidores_ativos': consumidores_ativos,
                    'consumidores_total': consumidores_total
                }

                for cid, data in consumer_state.items():
                    stats_copy[f"Consumidor-{cid}"] = {
                        'processados': data['processados'],
                        'alertas': data['alertas'],
                        'ultima_atividade': data['last_activity'].strftime("%H:%M:%S")
                    }

            stats_copy['__BUFFER__'] = get_queue_stats()

            RMG.update_stats(stats_copy)

        except Exception as e:
            print(f"[{thread_name}] Erro: {e}")
            time.sleep(1)

    # REGISTAR THREAD COMO INATIVA
    with stats_thread_lock:
        stats_thread_state['active'] = False

    print(f"[{thread_name}] Terminou de forma limpa")

# COMANDOS DE ESTATÍSTICAS

def cmd_stop_stats():
    # Para a thread de estatísticas (gracioso)
    with stats_thread_lock:
        if stats_thread_state['thread'] is None or not stats_thread_state['thread'].is_alive():
            print(" Thread de estatísticas já está parada!")
            return

        if stats_thread_state['stop_event'].is_set():
            print(" Thread de estatísticas já está a parar...")
            return

        print(" A sinalizar thread de estatísticas para parar...")
        stats_thread_state['stop_event'].set()

    RMG.add_alert("SISTEMA: Estatísticas paradas")
    print(" Thread de estatísticas vai parar")


def cmd_start_stats():
    # Inicia a thread de estatísticas
    global thread_stats

    with stats_thread_lock:
        # Verificar se já está ativa
        if stats_thread_state['thread'] is not None and stats_thread_state['thread'].is_alive():
            print(" Thread de estatísticas já está activa!")
            return

        # Reset stop event
        stats_thread_state['stop_event'].clear()

        # Criar nova thread
        print(" A iniciar thread de estatísticas...")
        stats_thread_state['thread'] = threading.Thread(
            target=atualizar_estatisticas,
            daemon=False,
            name="Thread-Estatisticas"
        )
        stats_thread_state['thread'].start()
        stats_thread_state['active'] = True

    RMG.add_alert("SISTEMA: Estatísticas iniciadas")
    print(" Thread de estatísticas iniciada!")


def cmd_stats_status():
    # Mostra estado da thread de estatísticas
    with stats_thread_lock:
        if stats_thread_state['thread'] is None:
            status = " Não foi iniciada"
        elif not stats_thread_state['thread'].is_alive():
            status = " Parada"
        elif stats_thread_state['stop_event'].is_set():
            status = " A parar..."
        else:
            status = " Ativa"

        print(f"\n THREAD DE ESTATÍSTICAS: {status}\n")

# ==================== THREAD DE SUPERVISÃO ====================

def supervisor():
    global producer_pool, consumer_pool

    thread_name = threading.current_thread().name
    print(f"[{thread_name}] Iniciada")

    while not shutdown_event.is_set():
        try:
            time.sleep(SUPERVISOR_INTERVAL)

            if shutdown_event.is_set():
                break

            agora = datetime.now()

            # ============================================
            # VERIFICAR PRODUTORES
            # ============================================
            with producer_lock:
                for tipo, estado in producer_state.items():
                    if not estado['active']:
                        with shutdown_lock:
                            if is_shutting_down:
                                break

                        # VERIFICAR SE ESTÁ BLOQUEADO PARA RESTART
                        bloqueio = producer_restart_blocked.get(tipo)
                        if bloqueio and agora < bloqueio:
                            resto = (bloqueio - agora).total_seconds()
                            if resto % 5 < SUPERVISOR_INTERVAL:
                                print(f"[{thread_name}] {tipo}: A aguardar {resto:.0f}s para restart...")
                            continue

                        # Bloqueio expirou ou não existe
                        if bloqueio and agora >= bloqueio:
                            producer_restart_blocked[tipo] = None

                        # VERIFICAR AUTO RESTART
                        if not auto_restart_producers:
                            print(f"[{thread_name}] {tipo}: Auto-restart DESLIGADO")
                            continue

                        print(f"[{thread_name}] Produtor {tipo} falhou! Em restart...")
                        RMG.add_alert(f"SUPERVISOR: Produtor {tipo} restart OK")

                        estado['stop_event'].clear()

                        if tipo == 'CPU':
                            producer_pool.submit(produtor_cpu, datetime.now().timestamp())
                        elif tipo == 'RAM':
                            producer_pool.submit(produtor_ram, datetime.now().timestamp())
                        elif tipo == 'DISCO':
                            producer_pool.submit(produtor_disco, datetime.now().timestamp())

                        estado['active'] = True
                        estado['last_activity'] = agora

                    else:
                        delta = (agora - estado['last_activity']).total_seconds()
                        if delta > PRODUCER_TIMEOUT_LIMIT:
                            with shutdown_lock:
                                if is_shutting_down:
                                    break

                            print(f"[{thread_name}] Produtor {tipo} inativo há {delta:.0f}s!")
                            RMG.add_alert(f"SUPERVISOR: Produtor {tipo} inativo ({delta:.0f}s)")
                            estado['active'] = False

            # ============================================
            # VERIFICAR CONSUMIDORES
            # ============================================

            # OBTER LISTA DE CONSUMIDORES INATIVOS
            with consumer_lock:
                consumidores_inativos = [
                    cid for cid, estado in consumer_state.items()
                    if not estado['active']
                ]

                # MARCAR CONSUMIDORES ATIVOS COMO INATIVOS SE TIMEOUT
                for cid, estado in consumer_state.items():
                    if estado['active']:
                        delta = (agora - estado['last_activity']).total_seconds()
                        if delta > CONSUMER_TIMEOUT_LIMIT and not resource_queue.empty():
                            with shutdown_lock:
                                if is_shutting_down:
                                    break
                            print(f"[{thread_name}] Consumidor {cid} inativo há {delta:.0f}s!")
                            RMG.add_alert(f"SUPERVISOR: Consumidor {cid} inativo ({delta:.0f}s)")
                            estado['active'] = False
                            if cid not in consumidores_inativos:
                                consumidores_inativos.append(cid)

            # PROCESSAR CONSUMIDORES INATIVOS (FORA DO LOCK PRINCIPAL)
            for cid in consumidores_inativos:
                with shutdown_lock:
                    if is_shutting_down:
                        break

                # VERIFICAR SE FOI REMOVIDO MANUALMENTE
                with consumer_lock:
                    # Verificar se ainda existe (pode ter sido removido por outra thread)
                    if cid not in consumer_state:
                        continue  # já foi removido, saltar

                    if consumer_state[cid].get('removed_manually', False):
                        print(f"[{thread_name}] Consumidor {cid}: Removido manualmente")

                        # REMOVER COMPLETAMENTE DO CONSUMER_STATE
                        del consumer_state[cid]

                        # REMOVER DAS ESTATÍSTICAS
                        stats_key = f"Consumidor-{cid}"
                        if stats_key in consumer_stats:
                            del consumer_stats[stats_key]

                        print(f"[{thread_name}] Consumidor {cid}: Estado limpo (não reiniciar)")
                        continue  # NÃO REINICIA

                # VERIFICAR AUTO RESTART CONSUMIDORES
                if not auto_restart_consumers:
                    print(f"[{thread_name}] Consumidor {cid}: Auto-restart DESLIGADO")
                    continue

                # REINICIAR CONSUMIDOR
                print(f"[{thread_name}] Consumidor {cid} falhou! Em restart...")
                RMG.add_alert(f"SUPERVISOR: Consumidor {cid} restart OK")
                new_id = get_next_consumer_id()
                consumer_pool.submit(consumidor, new_id)

                # Criar novo estado para o novo consumidor (com novo ID)
                with consumer_lock:
                    consumer_state[new_id] = {
                        'last_activity': agora,
                        'active': True,
                        'processados': 0,
                        'alertas': 0,
                        'stop_event': threading.Event(),
                        'removed_manually': False
                    }

        except Exception as e:
            print(f"[{thread_name}] Erro: {e}")
            time.sleep(1)

    print(f"[{thread_name}] Terminou de forma limpa")

# ==================== ESTATÍSTICAS DO BUFFER ====================

def get_queue_stats():
    # Devolve estatísticas da fila
    return {
        'tamanho': resource_queue.qsize(),
        'maximo': QUEUE_MAX_SIZE,
        'percentagem': (resource_queue.qsize() / QUEUE_MAX_SIZE) * 100 if QUEUE_MAX_SIZE > 0 else 0
    }


# ==================== THREAD DE COMANDOS ====================

def console_command_handler():
    # Thread que lê comandos da consola enquanto o programa corre
    thread_name = threading.current_thread().name
    print(f"\n[{thread_name}] Iniciada")

    print("\n" + "=" * 60)
    print(" COMANDOS DISPONÍVEIS")
    print("=" * 60)
    print("  help                      - Mostra esta ajuda")
    print("  status                    - Estado geral do sistema")
    print("  stop_cpu [segundos]       - Pára CPU (opcional: espera Xs)")
    print("  stop_ram [segundos]       - Pára RAM (opcional: espera Xs)")
    print("  stop_disco [segundos]     - Pára DISCO (opcional: espera Xs)")
    print("  start_cpu                 - Inicia CPU manualmente")
    print("  start_ram                 - Inicia RAM manualmente")
    print("  start_disco               - Inicia DISCO manualmente")
    print("  toggle_restart            - Liga/Desliga auto-restart")
    print("  restart_status            - Estado do auto-restart")
    print("  add_consumer              - Adiciona 1 consumidor")
    print("  remove_consumer <id>      - Remove determinado consumidor")
    print("  scale_consumers <N>       - Ajusta para N consumidores")
    print("  stop_stats                - Pára thread de estatísticas")
    print("  start_stats               - Inicia thread de estatísticas")
    print("  stats_status              - Estado das estatísticas")
    print("  quit / exit               - Fecha o programa")
    print("=" * 60 + "\n")

    while not shutdown_event.is_set():
        try:
            command = input("Comando> ").strip().lower()

            # LOG DE COMANDOS
            if log_commands:
                timestamp = datetime.now().strftime(LOG_FORMAT)
                log_commands.write(f"[{timestamp}] Comando: {command}\n")
                log_commands.flush()

            parts = command.split()
            cmd = parts[0] if parts else ""
            arg = parts[1] if len(parts) > 1 else None

            if command == "help":
                cmd_help()

            elif command == "status":
                cmd_status()

            elif cmd == "stop_cpu":
                timeout = int(arg) if arg else 0
                cmd_stop_producer("CPU", timeout)

            elif cmd == "stop_ram":
                timeout = int(arg) if arg else 0
                cmd_stop_producer("RAM", timeout)

            elif cmd == "stop_disco":
                timeout = int(arg) if arg else 0
                cmd_stop_producer("DISCO", timeout)

            elif cmd == "start_cpu":
                cmd_start_producer("CPU")

            elif cmd == "start_ram":
                cmd_start_producer("RAM")

            elif cmd == "start_disco":
                cmd_start_producer("DISCO")

            elif command == "toggle_restart":
                cmd_toggle_restart()

            elif command == "restart_status":
                cmd_restart_status()

            # COMANDOS DE SCALING DE CONSUMIDORES
            elif command == "add_consumer":
                cmd_add_consumer()

            elif cmd == "remove_consumer" and arg:
                cmd_remove_consumer(arg)

            elif cmd == "scale_consumers" and arg:
                cmd_scale_consumers(arg)

            elif command == "stop_stats":
                cmd_stop_stats()

            elif command == "start_stats":
                cmd_start_stats()

            elif command == "stats_status":
                cmd_stats_status()

            elif command in ["quit", "exit"]:
                print(" A iniciar graceful shutdown...")
                RMG.root.after(0, graceful_shutdown)
                break

            elif command == "":
                continue

            else:
                print(f" Comando desconhecido: '{command}' (dá entrada de 'help')")

        except EOFError:
            print("\n Consola fechada")
            break
        except Exception as e:
            print(f"[{thread_name}] Erro: {e}")
            time.sleep(1)

    print(f"[{thread_name}] Terminou de forma limpa")


def cmd_help():
    # Mostra ajuda dos comandos
    print("\n" + "=" * 60)
    print(" COMANDOS DISPONÍVEIS")
    print("=" * 60)
    print("  help                      - Mostra esta ajuda")
    print("  status                    - Estado geral do sistema")
    print("  stop_cpu [segundos]       - Pára CPU (opcional: espera Xs)")
    print("  stop_ram [segundos]       - Pára RAM (opcional: espera Xs)")
    print("  stop_disco [segundos]     - Pára DISCO (opcional: espera Xs)")
    print("  start_cpu                 - Inicia CPU manualmente")
    print("  start_ram                 - Inicia RAM manualmente")
    print("  start_disco               - Inicia DISCO manualmente")
    print("  toggle_restart            - Liga/Desliga auto-restart")
    print("  restart_status            - Estado do auto-restart")
    print("  add_consumer              - Adiciona 1 consumidor")
    print("  remove_consumer <id>      - Remove consumidor específico")
    print("  scale_consumers <N>       - Ajusta para N consumidores")
    print("  stop_stats                - Pára thread de estatísticas")
    print("  start_stats               - Inicia thread de estatísticas")
    print("  stats_status              - Estado das estatísticas")
    print("  quit / exit               - Fecha o programa")
    print("=" * 60 + "\n")


def cmd_status():
    # Mostra estado geral do sistema
    print("\n" + "=" * 60)
    print(" ESTADO GERAL DO SISTEMA")
    print("=" * 60)

    with producer_lock:
        produtores_ativos = sum(1 for e in producer_state.values() if e['active'])
        produtores_total = len(producer_state)

    with consumer_lock:
        consumidores_ativos = sum(1 for e in consumer_state.values() if e['active'])
        consumidores_total = len(consumer_state)

    # ESTADO DA THREAD DE ESTATÍSTICAS
    with stats_thread_lock:
        stats_ativa = stats_thread_state['active'] and (
            stats_thread_state['thread'] is not None and
            stats_thread_state['thread'].is_alive()
        )

    fila_tamanho = resource_queue.qsize()
    shutdown_ativo = shutdown_event.is_set()
    restart_estado = " LIGADO" if auto_restart_producers else " DESLIGADO"


    restart_estado = " LIGADO" if auto_restart_producers else " DESLIGADO"

    print(f"  Produtores:     {produtores_ativos}/{produtores_total} ativos")
    print(f"  Consumidores:   {consumidores_ativos}/{consumidores_total} activos")
    print(f"  Estatísticas:   {'ATIVAS' if stats_ativa else ' PARADAS'}")
    print(f"  Fila:           {fila_tamanho}/{QUEUE_MAX_SIZE} mensagens")
    print(f"  Auto-Restart:   {restart_estado}")
    print(f"  Shutdown:       {'ATIVO' if shutdown_ativo else 'INATIVO'}")
    print("=" * 60 + "\n")


# COMANDOS DE STOP/START PRODUTORES COM TIMEOUT

def cmd_stop_producer(tipo, timeout=0):
    # Sinaliza um produtor para parar. Opcional: timeout em segundos antes de restart
    tipo = tipo.upper()

    with producer_lock:
        if tipo not in producer_state:
            print(f" Produtor '{tipo}' não existe (CPU, RAM, DISCO)")
            return

        if producer_state[tipo]['stop_event'].is_set():
            print(f"  Produtor {tipo} já está parado!")
            return

        print(f" A sinalizar Produtor {tipo} para parar...")
        producer_state[tipo]['stop_event'].set()
        producer_state[tipo]['active'] = False

        if timeout > 0:
            producer_restart_blocked[tipo] = datetime.now() + timedelta(seconds=timeout)
            print(f" Supervisor bloqueado por {timeout}s")
        else:
            producer_restart_blocked[tipo] = None

    RMG.add_alert(f"SISTEMA: Produtor {tipo} parado")
    print(f" Produtor {tipo} vai parar")


def cmd_start_producer(tipo):
    # Inicia manualmente um produtor (se estiver parado)
    tipo = tipo.upper()

    with producer_lock:
        if tipo not in producer_state:
            print(f" Produtor '{tipo}' não existe (CPU, RAM, DISCO)")
            return

        if producer_state[tipo]['active']:
            print(f" Produtor {tipo} já está ativo!")
            return

        print(f" A iniciar Produtor {tipo} manualmente...")
        producer_state[tipo]['stop_event'].clear()
        producer_state[tipo]['active'] = True
        producer_restart_blocked[tipo] = None

        if tipo == 'CPU':
            producer_pool.submit(produtor_cpu, datetime.now().timestamp())
        elif tipo == 'RAM':
            producer_pool.submit(produtor_ram, datetime.now().timestamp())
        elif tipo == 'DISCO':
            producer_pool.submit(produtor_disco, datetime.now().timestamp())

    RMG.add_alert(f"SISTEMA: Produtor {tipo} iniciado manualmente")
    print(f" Produtor {tipo} iniciado!")


# COMANDOS DE TOGGLE RESTART

def cmd_toggle_restart():
    # Liga/Desliga o auto-restart de produtores
    global auto_restart_producers, auto_restart_consumers

    with shutdown_lock:
        auto_restart_producers = not auto_restart_producers
        auto_restart_consumers = auto_restart_producers  # Mantém sincronizado
        estado = " LIGADO" if auto_restart_producers else " DESLIGADO"

    print(f" Auto-restart: {estado}")
    RMG.add_alert(f"SISTEMA: Auto-restart {estado}")


def cmd_restart_status():
    # Mostra estado atual do auto-restart
    estado = " LIGADO" if auto_restart_producers else " DESLIGADO"
    print(f"\n ESTADO DO AUTO-RESTART: {estado}\n")


# COMANDOS DE SCALING DE CONSUMIDORES

def cmd_add_consumer():
    # Adiciona um novo consumidor dinamicamente
    global consumer_pool

    new_id = get_next_consumer_id()

    print(f" A adicionar Consumidor-{new_id}...")
    consumer_pool.submit(consumidor, new_id)

    RMG.add_alert(f"SISTEMA: Consumidor-{new_id} adicionado")
    print(f" Consumidor-{new_id} adicionado!")


def cmd_remove_consumer(id_str):
    # Remove um consumidor específico (stop gracioso)
    try:
        cid = int(id_str)
    except ValueError:
        print(f" ID inválido: {id_str}")
        return

    with consumer_lock:
        if cid not in consumer_state:
            print(f" Consumidor-{cid} não existe")
            return

        if consumer_state[cid]['stop_event'].is_set():
            print(f" Consumidor-{cid} já está parado!")
            return

        print(f" A sinalizar Consumidor-{cid} para parar...")
        consumer_state[cid]['stop_event'].set()
        consumer_state[cid]['active'] = False
        consumer_state[cid]['removed_manually'] = True

    RMG.add_alert(f"SISTEMA: Consumidor-{cid} removido")
    print(f" Consumidor-{cid} vai parar")


def cmd_scale_consumers(target_str):
    # Ajusta número de consumidores para um valor alvo
    try:
        target = int(target_str)
    except ValueError:
        print(f" Número inválido: {target_str}")
        return

    if target < 1:
        print(" Mínimo de 1 consumidor necessário")
        return

    with consumer_lock:
        atuais = sum(1 for e in consumer_state.values() if e['active'])
        ativos = [cid for cid, e in consumer_state.items() if e['active']]

    print(f" Consumidores atuais: {atuais} | Alvo: {target}")

    if target > atuais:
        # Adicionar consumidores
        for i in range(target - atuais):
            cmd_add_consumer()
            time.sleep(0.3)
    elif target < atuais:

        # ORDENAR FORA DO LOCK
        ativos.sort(reverse=True)

        for i in range(atuais - target):
            if i < len(ativos):
                cmd_remove_consumer(str(ativos[i]))
                time.sleep(0.3)
    else:
        print(" Já está no número alvo!")


# ========== GRACEFUL SHUTDOWN ORQUESTRADO ====================

def graceful_shutdown():
    # Executa shutdown ordenado de TODAS as threads
    global is_shutting_down

    with shutdown_lock:
        if is_shutting_down:
            print(" Shutdown já em progresso...")
            return
        is_shutting_down = True

    print("\n" + "=" * 60)
    print(" A INICIAR GRACEFUL SHUTDOWN ORQUESTRADO")
    print("=" * 60)

    RMG.add_alert("SISTEMA: A encerrar (graceful shutdown)...")

    # ============================================
    # PARAR PRODUTORES (um a um)
    # ============================================
    print("\n A parar produtores...")
    with producer_lock:
        for tipo, estado in producer_state.items():
            print(f"   {tipo}: A sinalizar para parar...")
            estado['stop_event'].set()
            estado['active'] = False
            time.sleep(0.3)

    # Aguardar produtores terminarem
    print("   A aguardar produtores terminarem...")
    timeout = 5
    start = time.time()
    while time.time() - start < timeout:
        with producer_lock:
            ativos = sum(1 for e in producer_state.values() if e['active'])
        if ativos == 0:
            print(f"   Todos produtores terminaram ({time.time() - start:.1f}s)")
            break
        time.sleep(0.5)
    else:
        print(f"   Timeout: Alguns produtores podem não ter terminado")

    # ============================================
    # AGUARDAR QUE BUFFER FIQUE VAZIO
    # ============================================
    print("\n A aguardar que o buffer fique vazio...")
    timeout = 30
    start = time.time()

    while time.time() - start < timeout:
        tamanho = resource_queue.qsize()
        if tamanho == 0:
            print(f"   Buffer vazio ({time.time() - start:.1f}s)")
            break
        print(f"   Buffer: {tamanho} mensagens... ({time.time() - start:.1f}s)")
        time.sleep(0.5)
    else:
        print(f"   Timeout: {resource_queue.qsize()} mensagens não processadas")

    # ============================================
    # PARAR CONSUMIDORES (um a um)
    # ============================================
    print("\n A parar consumidores...")
    with consumer_lock:
        consumidores_ativos = [cid for cid, e in consumer_state.items() if e['active']]

    for cid in consumidores_ativos:
        print(f"   Consumidor-{cid}: A sinalizar para parar...")
        with consumer_lock:
            if cid in consumer_state:
                consumer_state[cid]['stop_event'].set()
                consumer_state[cid]['active'] = False
        time.sleep(0.3)

    # Aguarda consumidores terminarem
    print("   A aguardar consumidores terminarem...")
    timeout = 10
    start = time.time()
    while time.time() - start < timeout:
        with consumer_lock:
            ativos = sum(1 for e in consumer_state.values() if e['active'])
        if ativos == 0:
            print(f"   Todos os consumidores terminaram ({time.time() - start:.1f}s)")
            break
        time.sleep(0.5)
    else:
        print(f"   Timeout: Alguns consumidores podem não ter terminado")

    # ============================================
    # PARAR ESTATÍSTICAS
    # ============================================
    print("\n A parar thread de estatísticas...")
    with stats_thread_lock:
        if stats_thread_state['thread'] and stats_thread_state['thread'].is_alive():
            stats_thread_state['stop_event'].set()
            stats_thread_state['thread'].join(timeout=5)
            print(f"   Estatísticas paradas")
        else:
            print(f"   Estatísticas já paradas")

    # ============================================
    # PARAR SUPERVISOR (último)
    # ============================================
    print("\n A parar supervisor...")
    shutdown_event.set()

    if supervisor_thread and supervisor_thread.is_alive():
        supervisor_thread.join(timeout=5)
        print(f"   Supervisor parado")
    else:
        print(f"   Supervisor já parado")

    # ============================================
    # GUARDAR ESTATÍSTICAS FINAIS
    # ============================================
    print("\n Estatísticas finais:")
    try:
        with stats_lock:
            total_processados = sum(d.get('processados', 0) for d in consumer_stats.values())
            total_alertas = sum(d.get('alertas', 0) for d in consumer_stats.values())
            print(f"   Total processados: {total_processados}")
            print(f"   Total alertas: {total_alertas}")
            print(f"   Consumidores ativos: {len(consumer_stats)}")
    except Exception as e:
        print(f"   Erro ao guardar estatísticas: {e}")

    # ============================================
    # FECHAR FICHEIROS DE LOG
    # ============================================
    print("\n A fechar ficheiros de log...")
    try:

        if LOG_TO_FILE:
            timestamp = datetime.now().strftime(LOG_FORMAT)

            if log_producers:
                log_producers.write(f"\n{'=' * 60}\n")
                log_producers.write(f" Shutdown: {timestamp}\n")
                log_producers.write(f"{'=' * 60}\n")
                log_producers.flush()
                log_producers.close()
                print("   producers.log fechado")

            if log_alerts:
                log_alerts.write(f"\n{'=' * 60}\n")
                log_alerts.write(f" Shutdown: {timestamp}\n")
                log_alerts.write(f"{'=' * 60}\n")
                log_alerts.flush()
                log_alerts.close()
                print("   alerts.log fechado")

            if log_commands:
                log_commands.write(f"\n{'=' * 60}\n")
                log_commands.write(f" Shutdown: {timestamp}\n")
                log_commands.write(f"{'=' * 60}\n")
                log_commands.flush()
                log_commands.close()
                print("   commands.log fechado")
        else:
            print("   Logs em ficheiro desativados")
    except Exception as e:
        print(f"   Erro ao fechar logs: {e}")

    # ============================================
    # FECHAR GUI
    # ============================================
    print("\n" + "=" * 60)
    print(" SHUTDOWN COMPLETO!")
    print("=" * 60)

    # Fechar GUI em segurança
    RMG.root.after(0, RMG.root.destroy)

# ==================== SIGNAL HANDLER ====================
# ==================== ISTO NÃO FUNCIONA!!!!!!!! =========

def signal_handler(sig, frame):
    # ISTO NÃO FUNCIONA!!!!!!!!
    print("\n Ctrl+C detetado!")
    graceful_shutdown()


# ==================== PROGRAMA PRINCIPAL ====================

if __name__ == "__main__":
    # 1. Criar GUI
    RMG = ResourceMonitorGUI()
    RMG.root.protocol("WM_DELETE_WINDOW", lambda: RMG.root.after(0, graceful_shutdown))

    # 2. Registar signal handler
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    # 3. Criar pools (aumentar max_workers para permitir scaling)
    producer_pool = ThreadPoolExecutor(max_workers=NUM_PRODUCERS + 5, thread_name_prefix="Produtor")
    consumer_pool = ThreadPoolExecutor(max_workers=NUM_CONSUMERS + 10, thread_name_prefix="Consumidor")

    # 4. Submeter produtores
    producer_pool.submit(produtor_cpu, 1)
    producer_pool.submit(produtor_ram, 1)
    producer_pool.submit(produtor_disco, 1)

    # 5. Submeter consumidores iniciais
    for i in range(NUM_CONSUMERS):
        consumer_pool.submit(consumidor, i + 1)
        with consumer_id_lock:
            consumer_id_counter = i + 1

    # 6. Criar threads manuais (daemon=False para graceful shutdown)
    thread_stats = threading.Thread(target=atualizar_estatisticas, daemon=False, name="Thread-Estatisticas")
    thread_stats.start()

    with stats_thread_lock:
        stats_thread_state['thread'] = thread_stats
        stats_thread_state['active'] = True

    supervisor_thread = threading.Thread(target=supervisor, daemon=False, name="Thread-Supervisor")
    supervisor_thread.start()

    # 7. Criar thread de comandos (daemon=True)
    console_thread = threading.Thread(target=console_command_handler, daemon=True, name="Thread-Console")
    console_thread.start()

    # 8. Iniciar GUI
    try:
        RMG.start()
    except KeyboardInterrupt:
        print("\n Interrupt!")
        graceful_shutdown()