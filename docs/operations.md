# Operação

O pipeline roda sozinho: todo dia às 20h de Brasília, a DAG `br_flights` confere os arquivos da ANAC e reconstrói o que mudou. O desenho está em [decisions.md](decisions.md), na seção "Orquestração (Airflow)".

Os comandos `docker compose` rodam da pasta `airflow/`. Os comandos `python` e `dbt` rodam da raiz do repositório, com a `.venv` ativa e o `.env` preenchido.

| Nome | Onde |
|---|---|
| Interface do Airflow | http://localhost:8080 |
| DAG | `br_flights` |
| Estado dos ingests | `_state/*.json`, no bucket do lake |
| Alertas | tópico `br-flights-alerts` do SNS |

## A execução do dia deu certo?

Na interface, **Dags → br_flights**: cada coluna da grade é uma execução.

```bash
docker compose exec airflow-scheduler airflow dags list-runs br_flights
```

O log de cada ingest lista os meses conferidos e termina com `stored=<n>`, o número de arquivos gravados:

- **Dia sem novidade:** `stored=0` nos ingests, com `repair_partitions` e `dbt_build` pulados. É o normal na maior parte dos dias.
- **Dia com novidade:** algum `stored` maior que zero, e `dbt_build` terminando com `ERROR=0`. Os avisos (`WARN`) são problemas conhecidos da fonte, descritos em `decisions.md`.
- **`not published`:** a ANAC ainda não publicou o mês. O arquivo de voos sai cerca de quatro semanas depois do fim do mês; os percentuais de atraso podem sair depois.

## Chegou um e-mail de falha

O e-mail sai depois da terceira tentativa, com a tarefa e o erro. O motivo está no fim do log da tarefa, na interface.

| Tarefa | Causa provável | O que fazer |
|---|---|---|
| `ingest_*`, com erro de rede (`name resolution`, `Connection refused`) | o site da ANAC fora do ar | nada: a execução seguinte confere os 13 meses mais recentes e recupera o que faltou |
| `ingest_*`, com `AWS error` | chave do pipeline inválida ou sem permissão | conferir a chave (última seção) |
| `dbt_build`, com um teste em `ERROR` | dado novo fora do esperado | ler o teste que falhou e decidir: corrigir o modelo ou registrar a exceção em `decisions.md` |
| `dbt_build`, com `Bytes scanned limit was exceeded` | meses demais para converter de uma vez | carregar em lotes (seção abaixo) |

Foi o que aconteceu em 2026-11-14: o site da ANAC ficou fora do ar durante as três tentativas, das 20h às 20h20, e a execução do dia seguinte rodou sem intervenção.

A conferência do histórico inteiro só acontece no dia 1. Se a falha for nesse dia, rode-a à mão: na interface, **Trigger**, com `full_check` ligado.

## Reprocessar à mão

Antes, pause a DAG, para duas execuções não gravarem o mesmo estado:

```bash
docker compose exec airflow-scheduler airflow dags pause br_flights
```

Conferir um mês de novo e reconstruir o que mudou:

```bash
python pipeline/ingest.py --month 2026-10
python pipeline/repair_partitions.py
cd dbt && dotenv -f ../.env run -- dbt build && cd ..
```

Se o arquivo da ANAC for igual ao último gravado, o ingest responde `unchanged` e o dbt não converte o mês de novo.

Quando há meses demais para o limite de 1 GB do workgroup, converta em lotes, repetindo até o log mostrar `0 left`, e depois rode o `dbt build`:

```bash
cd dbt && dotenv -f ../.env run -- dbt run -s stg_flights --vars "{stg_flights_max_months: 24}" && cd ..
```

No fim, religue a DAG:

```bash
docker compose exec airflow-scheduler airflow dags unpause br_flights
```

Ao ser religada, ela pode rodar na hora o último horário perdido.

## Desligar e ligar o Airflow

```bash
docker compose stop
docker compose start
```

O histórico das execuções fica no volume do Postgres; `docker compose down -v` apaga esse histórico. Um dia com a máquina desligada não é reposto, e a execução seguinte cobre o que mudou.

## Trocar a chave do pipeline

A chave do usuário `br-flights-pipeline` fica fora do Terraform e só existe na máquina que roda o Airflow.

1. No console, **IAM → Users → br-flights-pipeline → Security credentials → Create access key**.
2. Gravar a chave nova no perfil, com a região `us-east-1`:

   ```bash
   aws configure --profile br-flights-pipeline
   ```

3. Conferir se o `Arn` da resposta termina em `user/br-flights-pipeline`:

   ```bash
   aws sts get-caller-identity --profile br-flights-pipeline
   ```

4. No console, desativar a chave antiga, esperar uma execução terminar bem e só então apagá-la.

Se a chave vazou, desative a antiga antes de tudo.
