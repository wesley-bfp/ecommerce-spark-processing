from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, sum, avg, count, date_format
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType
import random
import os
import shutil
from datetime import datetime, timedelta

# --- CONFIGURAÇÃO ---
# Simula um Data Lake local
OUTPUT_DIR = "data_lake"

def init_spark():
    print("[INIT] Iniciando Cluster Spark Local...")
    return SparkSession.builder \
        .appName("Ecommerce_Batch_Processing") \
        .master("local[*]") \
        .config("spark.ui.showConsoleProgress", "false") \
        .getOrCreate()

def generate_fake_data(spark, rows=100000):
    """
    Gera 100 mil transações falsas para simular alto volume.
    """
    print(f"[EXTRACT] Gerando {rows} registros de vendas simuladas...")
    
    data = []
    categories = ['Eletronicos', 'Casa', 'Moda', 'Games', 'Livros']
    payments = ['Pix', 'Credito', 'Boleto']
    
    # Gerando dados rápidos na memória
    for _ in range(rows):
        date_time = datetime.now() - timedelta(days=random.randint(0, 30))
        data.append((
            str(random.randint(10000, 99999)), # transaction_id
            random.choice(categories),         # category
            random.choice(payments),           # payment
            round(random.uniform(20.0, 5000.0), 2), # amount
            date_time
        ))

    schema = StructType([
        StructField("id", StringType(), False),
        StructField("category", StringType(), False),
        StructField("payment_method", StringType(), False),
        StructField("amount", FloatType(), False),
        StructField("transaction_date", TimestampType(), False)
    ])

    return spark.createDataFrame(data, schema)

def process_data(df):
    """
    Transformação Silver -> Gold
    """
    print("[TRANSFORM] Aplicando regras de negócio e agregações...")
    
    # 1. Adiciona metadados de processamento
    df_silver = df.withColumn("processed_at", current_timestamp()) \
                  .withColumn("partition_date", date_format("transaction_date", "yyyy-MM-dd"))

    # 2. Agregação (Camada Gold): Vendas por Categoria e Método de Pagamento
    df_gold = df_silver.groupBy("category", "payment_method") \
                       .agg(
                           sum("amount").alias("total_sales"),
                           avg("amount").alias("avg_ticket"),
                           count("id").alias("total_transactions")
                       ) \
                       .orderBy(col("total_sales").desc())
    
    return df_silver, df_gold

def save_data_lake(df_silver, df_gold):
    """
    Salva em Parquet (Formato colunar otimizado)
    """
    print("[LOAD] Escrevendo no Data Lake...")
    
    # Limpa execução anterior
    if os.path.exists(OUTPUT_DIR):
        shutil.rmtree(OUTPUT_DIR)

    # SILVER: Particionamento (Crucial para performance em Big Data)
    # Isso cria pastas separadas por data automaticamente
    print(" -> Salvando Camada Silver (Transacional Particionada)...")
    df_silver.write.partitionBy("partition_date") \
             .mode("overwrite") \
             .parquet(f"{OUTPUT_DIR}/silver/transactions")

    # GOLD: Tabela final para BI
    print(" -> Salvando Camada Gold (Agregada)...")
    df_gold.write.mode("overwrite") \
           .parquet(f"{OUTPUT_DIR}/gold/sales_metrics")

if __name__ == "__main__":
    spark = init_spark()
    
    # Pipeline ETL
    df_raw = generate_fake_data(spark)
    df_silver, df_gold = process_data(df_raw)
    save_data_lake(df_silver, df_gold)
    
    print("\n--- PREVIEW DOS DADOS (GOLD) ---")
    df_gold.show()
    
    print("[SUCCESS] Pipeline Big Data finalizado com sucesso!")