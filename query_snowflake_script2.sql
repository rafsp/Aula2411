USE DATABASE DROGASIL_DW;

USE SCHEMA VENDAS;
SHOW STAGES;

TRUNCATE TABLE TB_VENDAS;
SELECT COUNT(*) AS total_registros FROM TB_VENDAS;

- Configurar contexto
USE ROLE SYSADMIN;
USE DATABASE DROGASIL_DW;
USE SCHEMA VENDAS;

-- Criar a STAGE
CREATE OR REPLACE STAGE STAGE_VENDAS
    COMMENT = 'Stage para arquivos de vendas';

-- Verificar se criou
SHOW STAGES;

CREATE OR REPLACE FILE FORMAT CSV_FORMAT
    TYPE = 'CSV'
    FIELD_DELIMITER = ','
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    NULL_IF = ('NULL', 'null', '');

-- Verificar se criou
SHOW FILE FORMATS;


LIST @STAGE_VENDAS;



SELECT $1, $2, $3, $4, $5 
FROM @STAGE_VENDAS/vendas_drogasil.csv
(FILE_FORMAT => 'CSV_FORMAT')
LIMIT 5;

COPY INTO TB_VENDAS (
    loja_id,
    data_venda,
    produto,
    categoria,
    quantidade,
    valor_unitario,
    valor_total,
    forma_pagamento,
    cpf_cliente
)
FROM @STAGE_VENDAS/vendas_drogasil.csv
FILE_FORMAT = (
    TYPE = 'CSV'
    FIELD_DELIMITER = ','
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
)
ON_ERROR = 'CONTINUE';

SELECT COUNT(*) AS total_registros FROM TB_VENDAS;

SELECT 
    DATE(data_venda) AS dia,
    COUNT(*) AS qtd_vendas,
    SUM(valor_total) AS faturamento
FROM TB_VENDAS
GROUP BY DATE(data_venda)
ORDER BY dia;


-- Ver histórico de carregamentos
SELECT 
    file_name,
    status,
    row_count,
    row_parsed,
    error_count,
    first_error_message
FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
    TABLE_NAME => 'TB_VENDAS',
    START_TIME => DATEADD(hours, -24, CURRENT_TIMESTAMP())
));

CREATE OR REPLACE STREAM STREAM_VENDAS_NOVOS
ON TABLE TB_VENDAS
SHOW_INITIAL_ROWS = FALSE;


CREATE OR REPLACE TABLE TB_PIPELINE_LOG (
    id NUMBER AUTOINCREMENT,
    data_execucao TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    registros_processados NUMBER,
    status VARCHAR(50),
    mensagem VARCHAR(500)
);

CREATE OR REPLACE TASK TASK_INGESTAO_VENDAS
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = '5 MINUTE'
    COMMENT = 'Task para ingestão automática de arquivos de vendas'
AS
    -- Carregar novos arquivos da STAGE
    COPY INTO TB_VENDAS (
        loja_id,
        data_venda,
        produto,
        categoria,
        quantidade,
        valor_unitario,
        valor_total,
        forma_pagamento,
        cpf_cliente
    )
    FROM @STAGE_VENDAS
    FILE_FORMAT = (
        TYPE = 'CSV'
        FIELD_DELIMITER = ','
        SKIP_HEADER = 1
    )
    ON_ERROR = 'CONTINUE';


ALTER TASK TASK_INGESTAO_VENDAS RESUME;

SHOW TASKS;


SELECT 
    name,
    state,
    scheduled_time,
    completed_time,
    error_message
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
    TASK_NAME => 'TASK_INGESTAO_VENDAS',
    SCHEDULED_TIME_RANGE_START => DATEADD(hour, -1, CURRENT_TIMESTAMP())
))
ORDER BY scheduled_time DESC;D


EXECUTE TASK TASK_INGESTAO_VENDAS;
SHOW TASKS;

SELECT COUNT(*) AS total_registros FROM TB_VENDAS;

select * from TB_PIPELINE_LOG;

ALTER TASK TASK_INGESTAO_VENDAS SUSPEND;

REMOVE @STAGE_VENDAS PATTERN = '.*';

LIST @STAGE_VENDAS;





