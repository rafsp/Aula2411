CREATE DATABASE IF NOT EXISTS DROGASIL_DW;

CREATE SCHEMA IF NOT EXISTS DROGASIL_DW.VENDAS;

USE DATABASE DROGASIL_DW;

USE SCHEMA VENDAS;

SHOW DATABASES LIKE 'DROGASIL%';


CREATE OR REPLACE TABLE TB_VENDAS (
    venda_id        INTEGER AUTOINCREMENT PRIMARY KEY,
    loja_id         VARCHAR(10) NOT NULL,
    data_venda      TIMESTAMP NOT NULL,
    produto         VARCHAR(100) NOT NULL,
    categoria       VARCHAR(50),
    quantidade      INTEGER NOT NULL,
    valor_unitario  DECIMAL(10,2) NOT NULL,
    valor_total     DECIMAL(10,2) NOT NULL,
    forma_pagamento VARCHAR(20),
    cpf_cliente     VARCHAR(14),
    data_carga      TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);

DESCRIBE TABLE TB_VENDAS;

CREATE OR REPLACE STAGE STG_VENDAS
    FILE_FORMAT = (TYPE = 'CSV' 
                   FIELD_DELIMITER = ','
                   SKIP_HEADER = 1
                   NULL_IF = ('NULL', 'null', ''));



INSERT INTO TB_VENDAS (loja_id, data_venda, produto, categoria, 
                       quantidade, valor_unitario, valor_total, 
                       forma_pagamento, cpf_cliente)
VALUES
-- Loja 001 - Shopping Morumbi
('001', '2025-01-15 08:30:00', 'Dipirona 500mg', 'Analgésicos', 
 2, 8.90, 17.80, 'PIX', '123.456.789-00'),
('001', '2025-01-15 09:15:00', 'Vitamina C 1g', 'Vitaminas', 
 1, 25.90, 25.90, 'Débito', '234.567.890-11'),
('001', '2025-01-15 10:00:00', 'Rivotril 2mg', 'Controlados', 
 3, 45.00, 135.00, 'Crédito', '345.678.901-22'),

-- Loja 002 - Av. Paulista  
('002', '2025-01-15 08:45:00', 'Protetor Solar FPS50', 'Dermocosméticos',
 1, 89.90, 89.90, 'Crédito', '456.789.012-33'),
('002', '2025-01-15 11:30:00', 'Omeprazol 20mg', 'Gastrointestinal',
 2, 32.50, 65.00, 'PIX', '567.890.123-44'),

-- Loja 003 - Shopping Eldorado
('003', '2025-01-15 14:20:00', 'Rivotril 2mg', 'Controlados',
 5, 45.00, 225.00, 'Dinheiro', '678.901.234-55'),
('003', '2025-01-15 15:00:00', 'Antibiótico Amoxicilina', 'Antibióticos',
 1, 42.00, 42.00, 'Débito', '789.012.345-66'),

-- Loja 004 - Shopping Ibirapuera
('004', '2025-01-15 16:30:00', 'Fraldas Pampers G', 'Infantil',
 2, 75.00, 150.00, 'Crédito', '890.123.456-77'),
('004', '2025-01-15 17:00:00', 'Rivotril 2mg', 'Controlados',
 4, 45.00, 180.00, 'PIX', '901.234.567-88'),

-- Loja 005 - Shopping Villa Lobos
('005', '2025-01-15 18:00:00', 'Shampoo Anticaspa', 'Higiene',
 1, 35.00, 35.00, 'Débito', '012.345.678-99'),
('005', '2025-01-15 19:30:00', 'Rivotril 2mg', 'Controlados',
 6, 45.00, 270.00, 'Crédito', '111.222.333-44');

-- Verificar dados inseridos
SELECT distinct count(*) as total_vendas FROM TB_VENDAS;


SELECT 
    forma_pagamento,
    COUNT(*) AS qtd_transacoes,
    SUM(valor_total) AS faturamento,
    ROUND(AVG(valor_total), 2) AS ticket_medio
FROM TB_VENDAS
GROUP BY forma_pagamento
ORDER BY faturamento DESC;


SELECT 
    forma_pagamento,
    COUNT(*) AS qtd_transacoes,
    SUM(valor_total) AS faturamento,
    ROUND(AVG(valor_total), 2) AS ticket_medio
FROM TB_VENDAS
GROUP BY forma_pagamento
ORDER BY faturamento DESC;


SELECT 
    loja_id,
    COUNT(*) AS qtd_vendas,
    SUM(valor_total) AS faturamento_total,
    ROUND(SUM(valor_total) / COUNT(*), 2) AS ticket_medio
FROM TB_VENDAS
GROUP BY loja_id
ORDER BY faturamento_total DESC;

SELECT 
    produto,
    categoria,
    SUM(quantidade) AS qtd_vendida,
    SUM(valor_total) AS faturamento
FROM TB_VENDAS
GROUP BY produto, categoria
ORDER BY qtd_vendida DESC
LIMIT 10;

SELECT 
    cpf_cliente,
    DATE(data_venda) AS data,
    SUM(quantidade) AS total_caixas,
    SUM(valor_total) AS valor_total,
    CASE 
        WHEN SUM(quantidade) > 3 THEN 'SUSPEITO'
        ELSE 'OK'
    END AS status_fraude
FROM TB_VENDAS
WHERE produto LIKE '%Rivotril%'
GROUP BY cpf_cliente, DATE(data_venda)
HAVING SUM(quantidade) > 3
ORDER BY total_caixas DESC;



SELECT 
    HOUR(data_venda) AS hora,
    COUNT(*) AS qtd_vendas,
    SUM(valor_total) AS faturamento
FROM TB_VENDAS
GROUP BY HOUR(data_venda)
ORDER BY hora;







-- Executar como ACCOUNTADMIN
USE ROLE ACCOUNTADMIN;

-- Criar usuário para Looker (sem MFA)
CREATE USER LOOKER_USER
    PASSWORD = 'SenhaForte123!'
    DEFAULT_WAREHOUSE = 'COMPUTE_WH'
    DEFAULT_ROLE = 'PUBLIC'
    MUST_CHANGE_PASSWORD = FALSE;

-- Dar permissões
GRANT ROLE SYSADMIN TO USER LOOKER_USER;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE PUBLIC;
GRANT USAGE ON DATABASE DROGASIL_DW TO ROLE PUBLIC;
GRANT USAGE ON SCHEMA DROGASIL_DW.VENDAS TO ROLE PUBLIC;
GRANT SELECT ON ALL TABLES IN SCHEMA DROGASIL_DW.VENDAS TO ROLE PUBLIC;