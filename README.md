## Informações acadêmicas

Projeto acadêmico colaborativo desenvolvido durante a disciplina *Arquitetura de Processamento de Dados em Tempo Real e Streaming*. Professor responsável [Carlos Carbonera](https://www.linkedin.com/in/carlos-eduardo-carbonera/). Colaboradores [Adriano Abreu](https://www.linkedin.com/in/adriano-machado-abreu/) e [Guilherme Marinho](https://www.linkedin.com/in/guilhermemarinho2002/).

Implementação baseada no post [Windowing in Apache Flink](https://www.conduktor.io/glossary/windowing-in-apache-flink-tumbling-sliding-and-session-windows#integration-with-apache-kafka), passado durante aula como projeto para casa.

---

## Sobre

Aplicação de monitoramento de sensor de temperatura com Apache Kafka e Flink. Lê eventos de um tópico Kafka `sensor-readings`, calcula a temperatura média por sensor em janelas de 5 minutos e identifica médias maiores que 80°.

O Apache Flink é o framework processador de streams. O Apache Kafka fornece a infraestrutura de streams de eventos e funciona como produtor, recebendo leituras dos sensores de temperatura:

```json
{
  "sensorId": "sensor-1",
  "timestamp": 1767261600000,
  "temperature": 75.5
}
```

A implementação da aplicação é feita em Java, utilizando a `DataStream API`, compilada para um único JAR e executada pelo Apache Flink, sendo responsável por:

1. Consumir os eventos Kafka;
2. Deserializar o JSON;
3. Aplicar *timestamps* e *watermarks*;
4. Agrupar os eventos por sensor;
5. Aplicar o janelamento e agregação;
6. Identificar anomalias e eventos atrasados.

O sistema produz alertas quando a temperatura média fica acima de 80°.

---

## Instalação Local

As dependências principais do projeto são:

| Dependência | Descrição | 
| :--- | :--- |
| `openjdk-11` | Java 11 |
| `maven` | *Build System* e gerenciador de dependências no ambiente Java |
| Flink instalado em `$HOME/opt` | Infraestrutura que executa os jobs | 
| Kafka instalado em `$HOME/opt` | Broker que recebe e armazena eventos | 
| Flink declarado no `pom.xml` | Bibliotecas Java utilizadas pelo nosso código | 
| Kafka Connector no `pom.xml` | Biblioteca Java que permite ao nosso código conversar com Kafka |

Caso utilize *Arch Linux* (ou distros derivadas):

```bash
chmod +x *.sh
./setup.sh
source ./env.sh
```

### Maven

| Função | Comando |
| :----: | :-----: |
| Validar configuração do projeto | `mvn validate` |
| Conferir árvore de dependências | `mvn dependency:tree` |
| Compilar para bytecode e empacotar JAR | `mvn clean package` |

> Nota: as dependências ficarão em `$HOME/.m2/repository`, nossa aplicação em `./target/app.jar`

## Classes Java

| Classe | Responsabilidade |
| :----- | :--------------- |
|SensorReading	| Representa uma leitura de temperatura |
|WindowAverage	Representa| a média calculada para uma janela |
|SensorReadingDeserializationSchema	Converte| JSON recebido do Kafka em objetos Java |
|TemperatureAverageAggregator	Calcula| incrementalmente soma e quantidade de leituras |
|WindowAverageProcessFunction	Acrescenta| informações da janela ao resultado |
|SensorTemperatureMonitor	Define| e executa o pipeline Flink |
