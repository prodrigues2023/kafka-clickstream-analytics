# Kafka Clickstream Analytics

> Tráfego simulado de e-commerce passando pelo Apache Kafka a dezenas de milhares de eventos por
> segundo, com o comportamento sob carga e falha medido em vez de apenas afirmado.

[![Fase](https://img.shields.io/badge/fase-2%20contratos-blue)](./ROADMAP.md)
[![ADRs](https://img.shields.io/badge/ADRs-7-green)](./docs/adr)
[![Licença](https://img.shields.io/badge/licen%C3%A7a-MIT-lightgrey)](./LICENSE)

**English:** [README.md](./README.md)

**Status:** design e contratos. Ainda não há código para rodar, e nenhum número de desempenho aqui é
uma medição.

## O que vai mostrar

- Um gerador de carga com taxa ajustável e cenários: flash sale, bot, duplicados, registros ruins
- Um cluster Kafka de 3 brokers, 12 partições, com chave por sessão do visitante
- Dois consumer groups independentes lendo o mesmo tópico
- Entrega at-least-once, deduplicação e um tópico de dead-letter
- Um console com throughput, consumer lag e o funil de compra
- Uma reconciliação que confere o que chegou contra o que foi enviado

**Meta:** 50.000 eventos/s sustentados e 100.000 de pico em um notebook. A medir.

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
