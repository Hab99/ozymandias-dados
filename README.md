# Ozymandias: dados

Pipeline de dados no Databricks para uma agência fictícia de automação. Os dados passam pelas camadas bronze, silver e gold e chegam a quatro dashboards.

> Projeto pessoal, feito nas férias por curiosidade. O objetivo foi entender mais a fundo a área de dados e as ferramentas usadas hoje no mercado. Todos os dados são fictícios.

## Como funciona

```mermaid
flowchart LR
    S3[Supabase Storage<br/>Parquet] --> B[bronze]
    IBGE[API do IBGE] --> B
    B --> S[silver]
    S --> G[gold]
    G --> D[4 dashboards]
    S --> T[14 testes de qualidade]
```

| Camada | O que faz |
|---|---|
| **bronze** | Copia os dados da origem e registra de onde vieram e quando foram carregados |
| **silver** | Ajusta tipos, remove duplicatas e marca problemas. São 6 tabelas em Python |
| **gold** | Organiza os dados para responder às perguntas do negócio. São 4 tabelas em SQL |

Um job executa a ingestão, o pipeline e os testes, nessa ordem.

## Ferramentas

Databricks (Lakeflow, Unity Catalog, AI/BI e Asset Bundles), PySpark, SQL, Python e Supabase Storage.

## Perguntas que a diretoria faz

| Dashboard | Perguntas |
|---|---|
| Comercial | Quantos pedidos viram contrato? Por qual canal? |
| Financeiro | Quanto entrou? Quanto venceu? Quanto tempo o cliente leva para pagar? |
| Operações | Quanto tempo cada fase leva? Onde os projetos travam? |
| Pricing | Como está o preço em relação aos concorrentes? Ele explica as recusas? |

## As 6 fases

Solicitação → Proposta → Sinal de 50% → Desenvolvimento → Homologação → Entrega final

As mudanças de estado permitidas, e quem pode fazer cada uma, estão em [`maquina_de_estados.py`](dados/src/ozymandias_etl/utilities/maquina_de_estados.py). Se o pagamento final vence, o projeto não volta de fase: uma nova cobrança é gerada.

## Decisões

- **Dados pessoais param na bronze.** Nome, e-mail e telefone não chegam à silver nem à gold.
- **Problema é marcado, não apagado.** Apagar um projeto mudaria a receita.
- **O histórico é a fonte principal.** Funil e tempo por fase vêm dos eventos, não do estado atual.
- **Chaves ficam fora do código.** São lidas do cofre de segredos do Databricks.

## Dados sintéticos iniciais

Adaptei as planilhas de e-commerce de um curso de Databricks para o contexto da agência e gerei o restante: 50 clientes, 20 serviços, 600 projetos, 660 preços de concorrentes e 6.644 eventos. Os arquivos estão em `dados/raw` (CSV) e `dados/parquet`.

## Como rodar

Você precisa da CLI do Databricks, de um workspace com o catálogo `ozymandias_v1` (schemas `bronze`, `silver` e `gold`) e de um bucket compatível com S3.

1. Envie os arquivos de `dados/parquet` para o bucket.
2. Troque o `host` em `dados/databricks.yml` e o endpoint, a região e o bucket em `dados/src/ozymandias_ingestao/ingestao_bronze.py`.
3. Guarde as chaves do bucket e execute:

```bash
databricks secrets create-scope ozymandias
databricks secrets put-secret ozymandias supabase_s3_access_key
databricks secrets put-secret ozymandias supabase_s3_secret_key

cd dados
databricks bundle validate --strict
databricks bundle deploy -t dev
databricks bundle run ozymandias_job -t dev
```

## Próximo passo

**Extração incremental por `seq`:** hoje cada carga substitui a anterior. A ideia é buscar só os eventos novos.
