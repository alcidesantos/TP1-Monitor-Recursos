# ===== resource_monitor_gui.py =====
import tkinter as tk
import queue
import os
from datetime import datetime

from config import *

class ResourceMonitorGUI:
    def __init__(self):
        self.root = tk.Tk()
        self.root.title("Monitor de Recursos - Histórico")
        self.root.geometry("1200x700")

        self.debug_mode = DEBUG_MODE

        if self.debug_mode:

            self.queue_max_size =  QUEUE_MAX_SIZE

            # === FRAME SUPERIOR (CPU, RAM, DISCO) ===
            self.frame_principal = tk.Frame(self.root)
            self.frame_principal.pack(fill='x', padx=10, pady=(10, 5))

            self.frame_principal.grid_columnconfigure(0, weight=1)
            self.frame_principal.grid_columnconfigure(1, weight=1)
            self.frame_principal.grid_columnconfigure(2, weight=1)

            # CPU
            self.frame_cpu = tk.LabelFrame(self.frame_principal, text="CPU", font=('Arial', 12, 'bold'), fg='blue')
            self.frame_cpu.grid(row=0, column=0, sticky='nsew', padx=5, pady=5)
            self.text_cpu = tk.Text(self.frame_cpu, bg='lightblue', fg='darkblue', font=('Consolas', 10), height=15)
            self.text_cpu.pack(expand=True, fill='both', padx=5, pady=5)

            # RAM
            self.frame_ram = tk.LabelFrame(self.frame_principal, text="RAM", font=('Arial', 12, 'bold'), fg='green')
            self.frame_ram.grid(row=0, column=1, sticky='nsew', padx=5, pady=5)
            self.text_ram = tk.Text(self.frame_ram, bg='lightgreen', fg='darkgreen', font=('Consolas', 10), height=15)
            self.text_ram.pack(expand=True, fill='both', padx=5, pady=5)

            # DISCO
            self.frame_disco = tk.LabelFrame(self.frame_principal, text="DISCO", font=('Arial', 12, 'bold'), fg='orange')
            self.frame_disco.grid(row=0, column=2, sticky='nsew', padx=5, pady=5)
            self.text_disco = tk.Text(self.frame_disco, bg='lightyellow', fg='darkorange', font=('Consolas', 10), height=15)
            self.text_disco.pack(expand=True, fill='both', padx=5, pady=5)

        else:
            self.frame_principal = None  # Não criar frame de recursos
            self.text_cpu = None
            self.text_ram = None
            self.text_disco = None

            # Ajustar tamanho da janela para modo produção
            self.root.geometry("600x400")
            self.root.title("Monitor de Recursos - Alertas")

        # === FRAME INFERIOR (ALERTAS + ESTATÍSTICAS) ===
        self.frame_inferior = tk.Frame(self.root)
        self.frame_inferior.pack(fill='both', expand=True, padx=10, pady=5)

        if self.debug_mode:

            self.frame_inferior.grid_columnconfigure(0, weight=3)  # Alertas 60%
            self.frame_inferior.grid_columnconfigure(1, weight=2)  # Stats 40%
        else:
            # Produção: 100% alertas
            self.frame_inferior.grid_columnconfigure(0, weight=1)

        # Alertas
        self.frame_alertas = tk.LabelFrame(self.frame_inferior, text="ALERTAS", font=('Arial', 12, 'bold'), fg='red')
        self.frame_alertas.grid(row=0, column=0, sticky='nsew', padx=(0, 5), pady=5)
        self.text_alertas = tk.Text(self.frame_alertas, state='disabled', bg='black', fg='red', font=('Consolas', 10))
        self.text_alertas.pack(expand=True, fill='both', padx=5, pady=5)

        # Estatísticas
        if self.debug_mode:
            self.frame_stats = tk.LabelFrame(self.frame_inferior, text="ESTATÍSTICAS", font=('Arial', 12, 'bold'), fg='purple')
            self.frame_stats.grid(row=0, column=1, sticky='nsew', padx=(5, 0), pady=5)
            self.text_stats = tk.Text(self.frame_stats, bg='lavender', fg='purple', font=('Consolas', 10))
            self.text_stats.pack(expand=True, fill='both', padx=5, pady=5)
        else:
            self.frame_stats = None
            self.text_stats = None

        # Fila de mensagens
        self.message_queue = queue.Queue()

        # Iniciar processamento
        self.root.after(100, self._process_messages)

    def add_alert(self, message):

        if LOG_TO_FILE:
            try:
                with open(os.path.join(LOG_DIR, LOG_ALERTS), 'a') as f:
                    timestamp = datetime.now().strftime(LOG_FORMAT)
                    f.write(f"[{timestamp}] {message}\n")
                    f.flush()
            except Exception as e:
                print(f" Erro ao escrever log de alerta: {e}")

        self.message_queue.put(('alert', message))

    def add_value(self, resource_type, value):
        # Adiciona um valor ao histórico do recurso específico
        # Em modo produção, não adicionar valores (poupa recursos)
        if not self.debug_mode:
            return

        self.message_queue.put(('value', resource_type, value))

    def update_stats(self, stats_dict):
        # Atualiza a frame de estatísticas com dados dos consumidores
        # Em modo produção, não atualizar stats (poupa recursos)
        if not self.debug_mode:
            return

        self.message_queue.put(('stats', stats_dict))

    def _process_messages(self):
        while not self.message_queue.empty():
            msg = self.message_queue.get()

            if msg[0] == 'alert':
                self.text_alertas.config(state='normal')
                timestamp = datetime.now().strftime("%H:%M:%S")
                self.text_alertas.insert(tk.END, f"[{timestamp}] {msg[1]}\n")
                self.text_alertas.see(tk.END)
                self.text_alertas.config(state='disabled')

            elif msg[0] == 'value':
                if not self.debug_mode:
                    continue

                resource_type, value = msg[1], msg[2]
                timestamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]

                if resource_type == 'CPU':
                    self.text_cpu.insert(tk.END, f"[{timestamp}] {value:05.2f}%\n")
                    self.text_cpu.see(tk.END)
                elif resource_type == 'RAM':
                    self.text_ram.insert(tk.END, f"[{timestamp}] {value:05.2f}%\n")
                    self.text_ram.see(tk.END)
                elif resource_type == 'DSK':
                    self.text_disco.insert(tk.END, f"[{timestamp}] {value:05.2f}%\n")
                    self.text_disco.see(tk.END)

            elif msg[0] == 'stats':
                if not self.debug_mode or not self.text_stats:
                    continue

                stats_dict = msg[1]
                self.text_stats.config(state='normal')
                self.text_stats.delete('1.0', tk.END)

                # Cabeçalho
                header = f"{'Entidade':<15} {'Processados':<12} {'Alertas':<10} {'Última Atividade':<20}\n"
                self.text_stats.insert(tk.END, header)
                self.text_stats.insert(tk.END, "=" * 57 + "\n")

                # MOSTRAR INFO GERAL (consumidores + buffer)
                info = stats_dict.get('__INFO__')
                buffer = stats_dict.get('__BUFFER__')

                if info or buffer:
                    if info:
                        ativos = info.get('consumidores_ativos', 0)
                        total = info.get('consumidores_total', 0)
                        self.text_stats.insert(tk.END, f"👥 Consumidores: {ativos}/{total}\n")

                    if buffer:
                        tamanho = buffer.get('tamanho', 0)
                        maximo = buffer.get('maximo', self.queue_max_size)
                        percentagem = buffer.get('percentagem', 0)

                        if percentagem < 50:
                            indicador = "OK"
                        elif percentagem < 80:
                            indicador = "="
                        else:
                            indicador = "KO"

                        self.text_stats.insert(tk.END, f"{indicador} Buffer: {tamanho}/{maximo}\n")

                    self.text_stats.insert(tk.END, "-" * 57 + "\n")

                # MOSTRAR CONSUMIDORES (exclui __INFO__ e __BUFFER__)
                for consumer_id, data in sorted(stats_dict.items()):
                    if consumer_id in ['__INFO__', '__BUFFER__']:
                        continue

                    if 'processados' not in data or 'alertas' not in data:
                        continue

                    line = f"{consumer_id:<15} {data['processados']:<12} {data['alertas']:<10} {data['ultima_atividade']}\n"
                    self.text_stats.insert(tk.END, line)

                #  TOTAIS
                total_processados = sum(
                    d.get('processados', 0)
                    for k, d in stats_dict.items()
                    if k != '__BUFFER__'
                )
                total_alertas = sum(
                    d.get('alertas', 0)
                    for k, d in stats_dict.items()
                    if k != '__BUFFER__'
                )
                self.text_stats.insert(tk.END, "=" * 57 + "\n")
                self.text_stats.insert(tk.END, f"{'TOTAL':<15} {total_processados:<12} {total_alertas:<10}\n")

                self.text_stats.config(state='disabled')

        self.root.after(100, self._process_messages)

    def start(self):
        self.root.mainloop()