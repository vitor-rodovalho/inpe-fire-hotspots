"""Código comum às DAGs da Frente C.

Módulos sem Airflow (testáveis em qualquer Python): config, sql, regras_saude,
api_lote. Os outros importam o Airflow ou as bibliotecas do Google, e só
dentro das funções o que for pesado, para a leitura das DAGs ficar rápida.
"""
