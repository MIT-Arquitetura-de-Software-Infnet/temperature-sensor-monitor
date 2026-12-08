## Informações acadêmicas

Projeto acadêmico colaborativo desenvolvido durante a disciplina *Arquitetura de Processamento de Dados em Tempo Real e Streaming*. Professor responsável [Carlos Carbonera](https://www.linkedin.com/in/carlos-eduardo-carbonera/). Colaboradores [Adriano Abreu](https://www.linkedin.com/in/adriano-machado-abreu/) e [Guilherme Marinho](https://www.linkedin.com/in/guilhermemarinho2002/).

Implementação baseada no post [Windowing in Apache Flink](https://www.conduktor.io/glossary/windowing-in-apache-flink-tumbling-sliding-and-session-windows#integration-with-apache-kafka), passado durante aula como projeto para casa.

---

## Escopo

O broker de eventos (Kafka) recebe e armazena os eventos publicados pelos produtores e produzidos a partir do *stream* de dados dos sensores de temperatura. O processador (Flink) consome os eventos e executa o processamento da *stream*. O tópico utilizado é `sensor-readings`, exemplo de mensagem:

```json
{
    "sensorId": "sensor-1",
    "timestamp": 160920919090,
    "temperature": 75.5
}
```

O pipeline de processamento executa as seguintes etapas:

1. Consome eventos do *broker*;
2. Desserializa as mensagens em objetos `SensorReading`;
3. Extrai o campo `timestamp` do evento e gera *watermarks*;
4. Agrupa os eventos por `sensorId`;
5. Calcula a média em *tumbling windows* de 5 minutos;
6. Emite alertas para médias superiores à 80°C;
7. Encaminha para uma *side output* os eventos que chegam depois do período de *allowed lateness*.

> Nota: O artigo original engloba *sliding windows* e *session windows* mas esta implementação engloba apenas *tumbling windows*.

---

## Estrutura do Projeto

```text
.
├── pom.xml
├── README.md
├── scripts/
│   ├── env.sh
│   ├── setup.sh
│   ├── run.sh
│   └── tproduzir-eventos.sh
└── src/
    └── main/
        └── java/
            └── com/example/temperaturesensor/
                ├── SensorTemperatureMonitor.java
                ├── aggregation/
                │   ├── TemperatureAverageAggregator.java
                │   └── WindowAverageProcessFunction.java
                ├── model/
                │   ├── SensorReading.java
                │   └── WindowAverage.java
                └── serialization/
                    └── SensorReadingDeserializationSchema.java
```

---

## Instalação Local

1. Instale `JDK11` e `Apache Maven` no seu sistema;
2. Execute o script `setup.sh` para instalar `Apache Kafka` e `Apache Flink`.

---

## Execução Local

A execução requer dois serviços: (i) broker de eventos Kafka; (ii) cluster Flink. Para executar o projeto, carregue o ambiente utilizando `source ./scripts/env.sh` e gere o identificador do cluster e formate o armazenamento KRaft:

> Nota: A formatação do KRaft só é necessária na primeira execução

```bash
cd "$KAFKA_HOME"
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"

bin/kafka-storage.sh format \
  --standalone \
  -t "$KAFKA_CLUSTER_ID" \
  -c config/kraft/reconfig-server.properties
```

Após isso, inicie o broker de eventos com `kafka-server-start.sh "$KAFKA_HOME/config/kraft/reconfig-server.properties"`.

Em outro terminal, carregue o ambiente, verifique a disponibilidade do broker, crie o tópico `sensor-readings`, valide o projeto Maven, compile a aplicação, empacote o JAR, verifique disponibilidade do cluster Flink e submeta o JAR em modo `detached`. Tudo isso é automatizado pelo script `run.sh`.

> Nota: a interface web do Flink estará disponível em <http://localhost:8081>

Finalmente, abra um terceiro terminal, carregue novamente o ambiente e execute o script `tproduzir-eventos.sh` para produzir alguns eventos e observar o funcionamento do sistema. Caso deseje produzir eventos manualmente:

```bash
kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic sensor-readings
```

Produza os JSONs com:

```bash
timestamp_ms="$(date +%s%3N)"
printf '{"sensorId":"sensor-1","timestamp":%s,"temperature":75.5}\n' "$timestamp_ms"
```

E acompanhe o estado do job pela saída do *TaskManager*:

```bash
tail -f "$FLINK_HOME"/log/*taskexecutor*.out
```

Para encerrar o cluster Flink, basta carregar o ambiente e utilizar o script `stop-cluster.sh`.
