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
Этап: Чтение 50000 записей завершено за 133.7381 сек. (2.674761 мс/чтение)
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
