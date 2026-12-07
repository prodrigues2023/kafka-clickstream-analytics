# Kafka Clickstream Analytics

> Tráfego simulado de e-commerce passando pelo Apache Kafka a dezenas de milhares de eventos por
> segundo, com o comportamento sob carga e falha medido em vez de apenas afirmado.

[![ci](https://github.com/prodrigues2023/kafka-clickstream-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/prodrigues2023/kafka-clickstream-analytics/actions/workflows/ci.yml)
[![Fase](https://img.shields.io/badge/fase-3%20implementa%C3%A7%C3%A3o-blue)](./ROADMAP.md)
[![ADRs](https://img.shields.io/badge/ADRs-7-green)](./docs/adr)
[![Licença](https://img.shields.io/badge/licen%C3%A7a-MIT-lightgrey)](./LICENSE)

**English:** [README.md](./README.md)

**Status:** a implementação de referência roda e é verificada pelo CI. O alto throughput **ainda não**
foi medido; isso é o Milestone 4.

![Console durante uma execução](./docs/images/console-running.png)

## O que mostra

- Um gerador de carga com taxa ajustável e cenários: flash sale, bot, duplicados, registros ruins
- Um cluster Kafka de 3 brokers, 12 partições, com chave por sessão do visitante
- Dois consumer groups independentes lendo o mesmo tópico
- Entrega at-least-once, deduplicação e um tópico de dead-letter
- Um console com throughput, consumer lag e o funil de compra
- Uma reconciliação que confere o que chegou contra o que foi enviado

**Meta:** 50.000 eventos/s sustentados e 100.000 de pico em um notebook. A medir.

## Como rodar

Precisa de Docker com Compose. Os limites de memória dos containers somam cerca de 7,5 GB, então
confira antes o que mais está rodando na máquina.

```sh
docker compose up -d --build
```

Abra http://localhost:8080, escolha uma taxa e clique em **Start run**. Depois de **Stop**, clique em
**Check this run** para reconciliar. `docker compose down -v` remove tudo, inclusive os dados.

Com `make` instalado: `make up`, `make e2e`, `make failures`, `make clean`.

![Console depois da reconciliação](./docs/images/console-reconciled.png)

## O que foi verificado

Resultados de [uma execução do CI](https://github.com/prodrigues2023/kafka-clickstream-analytics/actions/runs/47861007085) em um runner do GitHub, com taxas baixas. Mostram
correção, não capacidade.

| Verificação | Resultado |
| --- | --- |
| Duplicados, registros ruins, eventos atrasados e um bot | PASS: 59.989 eventos, 582 rejeições |
| Um de 3 brokers parado por 20 s | Escritas continuaram a 1.987/s de 2.000/s; PASS depois |
| ClickHouse parado e, em seguida, writer morto | PASS: 96.781 eventos, 915 rejeições |
| Taxa alterada no console, de 1.000/s para 3.000/s | 1.002/s e depois 3.023/s confirmados; PASS |

PASS significa que os eventos armazenados, o total dos pedidos e as rejeições são iguais ao que o
gerador registrou.

## Limites conhecidos

- Com um broker fora, o console leva cerca de 5 s para responder, o timeout das consultas ao Kafka.
- Somente para uso local: sem TLS, sem autenticação, portas presas em `127.0.0.1`.
- No Docker Desktop do autor, compartilhado com outras cargas, o relógio dos containers saltou cerca
  de 3 minutos. O ritmo de envio e o gráfico ao vivo usam relógio monotônico; os horários dos eventos
  e o cartão de atraso ainda dependem do relógio do sistema.

## Ordem de leitura

| Documento | Conteúdo |
| --- | --- |
| [Contexto](./docs/context.md) | Problema, escopo e o que fica de fora |
| [Kafka para quem usa filas](./docs/kafka-for-queue-users.md) | Para quem vem de RabbitMQ, SQS e ActiveMQ |
| [Fluxo de dados](./docs/diagrams/data-flow.md) | Componentes e caminho de escrita |
| [Gerador de carga](./docs/load-generator.md) | Simulação, cenários e respostas conhecidas |
| [Modelo de capacidade](./docs/capacity-model.md) | Estimativas e suas consequências |
| [Contratos](./docs/contracts) | Schema, tópicos, tabela, API do gerador, reconciliação |
| [Decisões](./docs/adr) | O porquê de cada escolha |
| [Roadmap](./ROADMAP.md) | Quatro milestones |

> Os documentos técnicos são mantidos em inglês.

## Autor

Paulo Roberto Franco Rodrigues — Solutions Architect.
[LinkedIn](https://linkedin.com/in/paulo-roberto-franco-rodrigues)

## Licença

MIT — veja [LICENSE](./LICENSE).
