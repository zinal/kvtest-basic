# kvtest-basic

## Initial runs

Network state:

```
demo@onprem-dp-demos-0:~$ ping onprem-dp-demos-1.int.zonne
PING onprem-dp-demos-1.int.zonne (192.168.1.13) 56(84) bytes of data.
64 bytes from 192.168.1.13: icmp_seq=1 ttl=64 time=0.142 ms
64 bytes from 192.168.1.13: icmp_seq=2 ttl=64 time=0.178 ms
64 bytes from 192.168.1.13: icmp_seq=3 ttl=64 time=0.140 ms
64 bytes from 192.168.1.13: icmp_seq=4 ttl=64 time=0.128 ms
64 bytes from 192.168.1.13: icmp_seq=5 ttl=64 time=0.120 ms
^C
--- onprem-dp-demos-1.int.zonne ping statistics ---
5 packets transmitted, 5 received, 0% packet loss, time 4074ms
rtt min/avg/max/mdev = 0.120/0.141/0.178/0.019 ms
```

Python run:

```
(venv) demo@onprem-dp-demos-0:~/kvtest-basic/python$ python3 ydb-read-rows.py -d /terttu1/db1 -e grpcs://onprem-dp-demos-1.int.zonne:2135 --skip-setup --read-count 50000
TLS: корневой сертификат /home/demo/ydb-ca-terttu1.crt
Аутентификация: пользователь root
Подключение к YDB установлено.
Пропущен этап настройки (создание и вставка).
Прогрев: 1000 операций чтения через transaction.execute (не входят в измерение)...
Начинаю чтение 50000 случайных записей через transaction.execute...
Этап: Чтение 50000 записей завершено за 263.2179 сек. (5.264357 мс/чтение)
Соединение с YDB/execute закрыто.
```

Java run:

```
(venv) demo@onprem-dp-demos-0:~/kvtest-basic/java/target/ydb-read-rows$ ./Run.sh -d /terttu1/db1 -e grpcs://onprem-dp-demos-1.int.zonne:2135 --skip-setup --read-count 50000
Аутентификация: пользователь root
TLS: корневой сертификат /home/demo/ydb-ca-terttu1.crt
Подключение к YDB установлено.
Пропущен этап настройки (создание и вставка).
Прогрев: 1000 операций чтения через transaction.execute (не входят в измерение)...
Начинаю чтение 50000 случайных записей через transaction.execute...
Этап: Чтение 50000 записей завершено за 200.9652 сек. (4.019305 мс/чтение)
Соединение с YDB/execute закрыто.
```

Golang run:

```
(venv) demo@onprem-dp-demos-0:~/kvtest-basic/go$ export PATH=/usr/local/go/bin:$PATH
(venv) demo@onprem-dp-demos-0:~/kvtest-basic/go$ go build
(venv) demo@onprem-dp-demos-0:~/kvtest-basic/go$ ./ydb-read-rows -d /terttu1/db1 -e grpcs://onprem-dp-demos-1.int.zonne:2135 --skip-setup --read-count 50000
Аутентификация: пользователь root
TLS: корневой сертификат /home/demo/ydb-ca-terttu1.crt
Подключение к YDB установлено.
Пропущен этап настройки (создание и вставка).
Прогрев: 1000 операций чтения через transaction.execute (не входят в измерение)...
Начинаю чтение 50000 случайных записей через transaction.execute...
Этап: Чтение 50000 записей завершено за 200.4124 сек. (4.008248 мс/чтение)
Соединение с YDB/execute закрыто.
```

## Tuning

For 8 vCPUs (7 given to YDB):

```yaml
    actor_system_config:
      use_auto_config: false
      use_shared_threads: true
      use_ring_queue: true
      executor:
        - {name: System, spin_threshold: '1', threads: 1, max_threads: 6, type: BASIC}
        - {name: User,   spin_threshold: '2000', threads: 4, max_threads: 6, type: BASIC}
        - {name: Batch,  spin_threshold: '1', threads: 1, max_threads: 6, type: BASIC}
        - {name: IO, threads: 1, type: IO}
        - {name: IC,     spin_threshold: '2000', threads: 1, max_threads: 6, time_per_mailbox_micro_secs: 100, max_avg_ping_deviation: 500, type: BASIC}
      scheduler: {progress_threshold: '10000', resolution: '64', spin_threshold: '0'}
      sys_executor: 0
      user_executor: 1
      batch_executor: 2
      io_executor: 3
      service_executor:
        - {executor_id: 4, service_name: Interconnect}
```

Main tuning comes in increased `spin_threshold` for `User` and `IC` pools.

Python run:

```
(venv) demo@onprem-dp-demos-0:~/kvtest-basic/python$ python3 ydb-read-rows.py -d /terttu1/db1 -e grpcs://onprem-dp-demos-4.int.zonne:2136 --skip-setup --read-count 50000
TLS: корневой сертификат /home/demo/ydb-ca-terttu1.crt
Discovery: включён
Аутентификация: пользователь root
Подключение к YDB установлено.
Пропущен этап настройки (создание и вставка).
Прогрев: 1000 операций чтения через transaction.execute (не входят в измерение)...
Начинаю чтение 50000 случайных записей через transaction.execute...
Этап: Чтение 50000 записей завершено за 123.6485 сек. (2.472970 мс/чтение)
Соединение с YDB/execute закрыто.
```

Java run:

```
(venv) demo@onprem-dp-demos-0:~/kvtest-basic/java/target/ydb-read-rows$ ./Run.sh -d /terttu1/db1 -e grpcs://onprem-dp-demos-4.int.zonne:2136 --skip-setup --read-count 50000
Аутентификация: пользователь root
TLS: корневой сертификат /home/demo/ydb-ca-terttu1.crt
Discovery: включён
Подключение к YDB установлено.
Пропущен этап настройки (создание и вставка).
Прогрев: 1000 операций чтения через transaction.execute (не входят в измерение)...
Начинаю чтение 50000 случайных записей через transaction.execute...
Этап: Чтение 50000 записей завершено за 68.5196 сек. (1.370392 мс/чтение)
Соединение с YDB/execute закрыто.
```

Golang run:

```
(venv) demo@onprem-dp-demos-0:~/kvtest-basic/go$ ./ydb-read-rows -d /terttu1/db1 -e grpcs://onprem-dp-demos-4.int.zonne:2136 --skip-setup --read-count 50000
Discovery: включён
Аутентификация: пользователь root
TLS: корневой сертификат /home/demo/ydb-ca-terttu1.crt
Подключение к YDB установлено.
Пропущен этап настройки (создание и вставка).
Прогрев: 1000 операций чтения через transaction.execute (не входят в измерение)...
Начинаю чтение 50000 случайных записей через transaction.execute...
Этап: Чтение 50000 записей завершено за 71.5305 сек. (1.430611 мс/чтение)
Соединение с YDB/execute закрыто.
```