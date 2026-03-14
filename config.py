# ===== config.py =====

# ================= CONFIGURAÇÕES GERAIS =================

# True: mostra também janelas com os valores de produção/leitura e estatísticas
# False: Mostra só a janela pedida no exercício
DEBUG_MODE = False

# Fronteira de monnitorização a ser considerada
# (inteiro entre 0 e 100)
CPU_THRESHOLD = 50
RAM_THRESHOLD = 10
DSK_THRESHOLD = 20

# Operador a ser considerado
# "ABOVE",
# "BELOW",
# "ABOVE_OR_EQUAL",
# "BELOW_OR_EQUAL"
CPU_ALERT_WHEN = "ABOVE"
RAM_ALERT_WHEN = "BELOW"
DSK_ALERT_WHEN = "BELOW"

# Tamanho do buffer (inteiro, por exemplo 50)
QUEUE_MAX_SIZE = 50

# Intervalo entre leituras (de cpu, ram, disco) em segundos
PRODUCER_INTERVAL = 0.1

# Deve ser igual à soma de produtores de cpu, ram e disco, neste caso,
NUM_PRODUCERS = 3

# Basta 1, mas o exercicio exige 3
NUM_CONSUMERS = 3

# Tempo máximo em segundos entre duas actividades de produção.
# Se for superior, a thread morre por falta de uso
PRODUCER_TIMEOUT_LIMIT = 10

# Tempo máximo em segundos entre duas actividades de consumo.
# Se for superior, a thread morre por falta de uso
CONSUMER_TIMEOUT_LIMIT = 30

# Tampo máximo em segundos que a thread espera pela chagada de dados para processar, senão segue em frente
QUEUE_TIMEOUT = 5

# Tempo máximo em segundos entre ciclos da supervisora
SUPERVISOR_INTERVAL = 1

# Tempo em segundos entre apresentações de estatísticas
STATS_UPDATE_INTERVAL = 2

# As threads se forem mortas, resuscitam (ou não)
AUTO_RESTART_PRODUCERS = True
AUTO_RESTART_CONSUMERS = True

# ================= CONFIGURAÇÕES DE LOG =================

# Ativar logs em ficheiro
LOG_TO_FILE = True

# Pasta para logs
LOG_DIR = "logs"

# Nome do ficheiro de log de leituras
LOG_PRODUCERS = "producers.log"

# Nome do ficheiro de log de alertas
LOG_ALERTS = "alerts.log"

# Nome do ficheiro de log de comandos
LOG_COMMANDS = "commands.log"

# Formato de timestamp nos registo de log
LOG_FORMAT = "%Y-%m-%d %H:%M:%S" # Formato de timestamp

