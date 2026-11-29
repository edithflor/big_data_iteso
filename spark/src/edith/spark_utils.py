import findspark
findspark.init()
from pyspark.sql import SparkSession
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType,
                               LongType, FloatType, DoubleType, BooleanType,
                               DateType, TimestampType, ArrayType)


class SparkUtils:

    def __init__(self, app_name, master="local[*]", spark_packages=None):
        builder = SparkSession.builder \
            .appName(app_name) \
            .master(master) \
            .config("spark.ui.port", "4040") \
            .config("spark.driver.memory", "4g")

        if spark_packages is not None:
            builder = builder.config("spark.jars.packages", spark_packages)

        self._spark = builder.getOrCreate()
        self.spark = self._spark

    @staticmethod
    def generate_schema(columns_info):
        tipos = {
            "string": StringType(),
            "int": IntegerType(),
            "long": LongType(),
            "float": FloatType(),
            "double": DoubleType(),
            "boolean": BooleanType(),
            "date": DateType(),
            "timestamp": TimestampType()
        }

        fields = []
        for columna in columns_info:
            nombre = columna[0]
            tipo = columna[1]

            if tipo == "struct":
                sub_schema = SparkUtils.generate_schema(columna[2])
                fields.append(StructField(nombre, sub_schema, True))
            elif tipo.startswith("array_"):
                tipo_elemento = tipo.replace("array_", "")
                fields.append(StructField(nombre, ArrayType(tipos[tipo_elemento]), True))
            else:
                fields.append(StructField(nombre, tipos[tipo], True))

        return StructType(fields)