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

### Dependências

> Nota: O script `setup.sh` instala as dependências automaticamente em `$HOME/opt`, caso deseje instalar manualmente, prossiga a leitura da seção e/ou respectivas documentações oficiais.

As dependências principais do projeto são:

| Dependência | Descrição | 
| :--- | :--- |
| `openjdk-11` | Java 11 |
| `maven` | *Build System* e gerenciador de dependências no ambiente Java |
| Flink instalado em `$HOME/opt` | Infraestrutura que executa os jobs | 
| Kafka instalado em `$HOME/opt` | Broker que recebe e armazena eventos | 
| Flink declarado no `pom.xml` | Bibliotecas Java utilizadas pelo nosso código | 
| Kafka Connector no `pom.xml` | Biblioteca Java que permite ao nosso código conversar com Kafka |

#### Java & Maven:

> Nota: Apache Flink 1.20.6 recomenda Java 11

```bash
sudo pacman -S jdk11-openjdk maven
```

#### Apache Flink

No diretório de escolha:

```bash
curl -fLO \
  https://dlcdn.apache.org/flink/flink-1.20.6/flink-1.20.6-bin-scala_2.12.tgz

tar -xzf flink-1.20.6-bin-scala_2.12.tgz
```

#### Apache Kafka

> Nota: versão 3.9.2 mantém compatibilidade com Java 11

No diretório de escolha:

```bash
curl -fLO \
  https://archive.apache.org/dist/kafka/3.9.2/kafka_2.13-3.9.2.tgz

tar -xzf kafka_2.13-3.9.2.tgz
```

---

### Execução

Para executar o projeto, basta executar o script `run.sh`. Caso deseje executar manualmente, siga as instruções abaixo.
