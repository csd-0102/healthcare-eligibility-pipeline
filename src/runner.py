import yaml
import re
from pathlib import Path
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, initcap, udf, lit
from pyspark.sql.types import StringType

spark = SparkSession.builder.appName("HealthcareEligibilityPipeline").getOrCreate()

def format_phone(phone):
    if phone is None:
        return None
    digits = re.sub(r"\D", "", phone)
    if len(digits) == 10:
        return f"{digits[0:3]}-{digits[3:6]}-{digits[6:]}"
    return None

format_phone_udf = udf(format_phone, StringType())

def parse_dob(dob, fmt):
    try:
        return datetime.strptime(dob, fmt).strftime("%Y-%m-%d")
    except Exception:
        return None

def load_partner_configs(config_dir="configs/partners"):
    configs = []
    for file in Path(config_dir).glob("*.yaml"):
        with open(file, "r") as f:
            configs.append(yaml.safe_load(f))
    return configs

def process_partner(cfg):
    df = spark.read.option("header", True).option(
        "delimiter", cfg["file"]["delimiter"]
    ).csv(cfg["file"]["path"])

    for src, tgt in cfg["schema"]["column_mapping"].items():
        df = df.withColumnRenamed(src, tgt)

    dob_format = cfg["transformations"]["dob_format"]
    parse_dob_udf = udf(lambda x: parse_dob(x, dob_format), StringType())

    df = (
        df.withColumn("first_name", initcap(col("first_name")))
          .withColumn("last_name", initcap(col("last_name")))
          .withColumn("email", lower(col("email")))
          .withColumn("phone", format_phone_udf(col("phone")))
          .withColumn("dob", parse_dob_udf(col("dob")))
          .withColumn("partner_code", lit(cfg["partner_code"]))
    )

    df = df.filter(col("external_id").isNotNull())
    return df

def main():
    final_df = None
    for cfg in load_partner_configs():
        partner_df = process_partner(cfg)
        final_df = partner_df if final_df is None else final_df.unionByName(partner_df)
    final_df.show(truncate=False)

if __name__ == "__main__":
    main()
