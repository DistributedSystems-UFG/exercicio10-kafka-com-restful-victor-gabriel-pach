# Exercício 10 — Kafka + REST (Python)

Este projeto é uma variação do Exercício 09, substituindo o uso de gRPC por uma API **RESTful** (HTTP + JSON) com Flask. O pipeline de eventos com Apache Kafka permanece idêntico.

## Arquitetura

```
[sensor.py] → (Kafka: temperature-raw) → [processor.py] → (Kafka: temperature-avg) → [service.py] ↔ [client.py]
```

- **sensor.py** — simula um sensor que publica leituras de temperatura no tópico `temperature-raw` sempre que há uma variação significativa (≥ 0.5°C)
- **processor.py** — consome o tópico `temperature-raw`, calcula a média das últimas 10 leituras e publica o resultado no tópico `temperature-avg`
- **service.py** — consome o tópico `temperature-avg`, armazena os dados em memória e expõe uma API REST com Flask para consulta
- **client.py** — cliente HTTP que consulta o serviço para obter a última média, o histórico completo e a média em um intervalo de tempo

## Tecnologias utilizadas

- Python 3
- Apache Kafka 3.7.0 (pub-sub)
- Flask (REST API)
- requests (cliente HTTP)
- kafka-python

## Pré-requisitos

- Duas instâncias EC2 com Amazon Linux 2023 (kernel 6.1)
- Java 17 instalado na EC2-1 (necessário para o Kafka)
- Python 3 e pip instalados nas duas instâncias
- Portas 9092, 2181 e 5000 liberadas no Security Group

## Configuração

Edite o arquivo `const.py` com o IP privado da EC2-1 (servidor):

```python
KAFKA_HOST   = "172.31.x.x"  # IP privado da EC2-1
SERVICE_HOST = "172.31.x.x"  # IP privado da EC2-1
SERVICE_PORT = "5000"
```

## Como executar

### EC2-1 (servidor) — abrir 4 terminais

**Terminal 1 — Zookeeper:**
```bash
cd ~/kafka
bin/zookeeper-server-start.sh config/zookeeper.properties
```

**Terminal 2 — Kafka broker:**
```bash
cd ~/kafka
bin/kafka-server-start.sh config/server.properties
```

**Terminal 3 — Criar tópicos e iniciar o processor:**
```bash
cd ~/kafka
bin/kafka-topics.sh --create --topic temperature-raw --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
bin/kafka-topics.sh --create --topic temperature-avg --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

cd ~/exercicio10-kafka-rest
python3 processor.py
```

**Terminal 4 — REST Service:**
```bash
cd ~/exercicio10-kafka-rest
python3 service.py
```

### EC2-2 (cliente) — abrir 2 terminais

**Terminal 1 — Sensor:**
```bash
python3 sensor.py
```

**Terminal 2 — Cliente REST (aguardar ~10 segundos):**
```bash
python3 client.py
```

## Endpoints REST disponíveis

| Método | Endpoint | Descrição |
|---|---|---|
| GET | `/latest` | Retorna a média mais recente de temperatura |
| GET | `/history` | Retorna o histórico completo de médias armazenadas |
| GET | `/range?start=<iso>&end=<iso>` | Retorna a média das leituras em um intervalo de tempo |

## Exemplo de saída do cliente

```
Latest average: {'average': 24.73, 'timestamp': '2026-05-11T01:23:45.123456'}
History (8 records):
  2026-05-11T01:22:01.000000 → 24.10°C
  2026-05-11T01:22:15.000000 → 24.35°C
  ...
Average in last hour: {'average': 24.52, 'timestamp': '2026-05-11T01:24:00.000000'}
```