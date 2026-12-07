# Kafka Clickstream Analytics

> Tráfego simulado de e-commerce passando pelo Apache Kafka a dezenas de milhares de eventos por
> segundo, com o comportamento sob carga e falha medido em vez de apenas afirmado.

[![ci](https://github.com/prodrigues2023/kafka-clickstream-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/prodrigues2023/kafka-clickstream-analytics/actions/workflows/ci.yml)
[![Fase](https://img.shields.io/badge/fase-4%20medido-blue)](./ROADMAP.md)
[![ADRs](https://img.shields.io/badge/ADRs-7-green)](./docs/adr)
[![Licença](https://img.shields.io/badge/licen%C3%A7a-MIT-lightgrey)](./LICENSE)

**English:** [README.md](./README.md)

**Status:** implementado, verificado pelo CI e medido em uma máquina pequena e compartilhada.
[Resultados completos](./docs/results.md) (em inglês).

| Medido em um runner do GitHub de 4 vCPU rodando tudo | |
| --- | --- |
| Maior taxa sustentada no pipeline inteiro, 5 minutos | 39.823 eventos/s, atraso p95 de 1,4 s |
| Só gerador e brokers, configuração padrão | 149.515 eventos/s |
| Um broker morto | Escritas pausaram até 6,5 a 8,5 s, nada perdido |
| Um writer morto | Suas partições esperaram até 51,6 s, nada perdido nem contado em dobro |

![Console durante uma execução](./docs/images/console-running.png)

## O que mostra

- Um gerador de carga com taxa ajustável e cenários: flash sale, bot, duplicados, registros ruins
- Um cluster Kafka de 3 brokers, 12 partições, com chave por sessão do visitante
- Dois consumer groups independentes lendo o mesmo tópico
- Entrega at-least-once, deduplicação e um tópico de dead-letter
- Um console com throughput, consumer lag e o funil de compra
- Uma reconciliação que confere o que chegou contra o que foi enviado

**Meta:** 50.000 eventos/s sustentados e 100.000 de pico. **Não demonstrada:** a maior taxa testada que
se sustentou foi 40.000/s, e o degrau seguinte, 80.000/s, não.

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

Resultados de [uma execução do CI](https://github.com/prodrigues2023/kafka-clickstream-analytics/actions/runs/47908388882) em um runner do GitHub, com taxas baixas. Mostram
correção, não capacidade.

| Verificação | Resultado |
| --- | --- |
| Duplicados, registros ruins, eventos atrasados e um bot | PASS: 59.986 eventos, 583 rejeições |
| Um de 3 brokers parado por 20 s | Escritas continuaram a 1.998/s de 2.000/s; PASS depois |
| ClickHouse parado e, em seguida, writer morto | PASS: 104.382 eventos, 990 rejeições |
| Taxa alterada no console, de 1.000/s para 3.000/s | 999/s e depois 2.925/s confirmados; PASS |
| Os 3 brokers parados por 45 s | PASS: 183.772 eventos, nenhum abandonado ou incerto |
| Schema Registry parado ao pedir uma execução | A execução começou quando ele voltou; PASS |

PASS significa que os eventos armazenados, o total dos pedidos e as rejeições são iguais ao que o
gerador registrou.

## Limites conhecidos

- Com um broker fora, o console leva cerca de 5 s para responder, o timeout das consultas ao Kafka.
- O produtor insiste por 120 s. Uma queda do Kafka mais longa perde eventos no gerador, que não tem
  outbox; o manifesto os conta. Uma queda assim não foi testada.
- Com o Kafka inacessível, parar uma execução espera os envios pendentes, por até 2 minutos.
- Os erros do cliente Kafka são registrados sem limitação: a queda de 45 s gerou 621 linhas no gerador
  e 1.234 no writer.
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
| [Resultados](./docs/results.md) | Medições de carga e falha, com seus limites |
| [Contratos](./docs/contracts) | Schema, tópicos, tabela, API do gerador, reconciliação |
| [Decisões](./docs/adr) | O porquê de cada escolha |
| [Roadmap](./ROADMAP.md) | Quatro milestones |

> Os documentos técnicos são mantidos em inglês.

## Autor

Paulo Roberto Franco Rodrigues — Solutions Architect.
[LinkedIn](https://linkedin.com/in/paulo-roberto-franco-rodrigues)

## Licença

MIT — veja [LICENSE](./LICENSE).
