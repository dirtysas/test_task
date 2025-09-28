import unittest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from pyspark.sql.functions import lit
from pyspark_product_categories.product_category_mapper import get_product_category_pairs_and_unassigned_products

class TestProductCategoryMapper(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder \
            .appName("TestProductCategoryMapper") \
            .master("local[*]") \
            .getOrCreate()

        cls.products_schema = StructType([
            StructField("product_id", IntegerType(), True),
            StructField("product_name", StringType(), True)
        ])
        cls.categories_schema = StructType([
            StructField("category_id", IntegerType(), True),
            StructField("category_name", StringType(), True)
        ])
        cls.product_category_links_schema = StructType([
            StructField("product_id", IntegerType(), True),
            StructField("category_id", IntegerType(), True)
        ])

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_all_products_with_categories(self):
        products_data = [(1, "Product A"), (2, "Product B")]
        categories_data = [(101, "Category X"), (102, "Category Y")]
        product_category_links_data = [(1, 101), (2, 102)]

        products_df = self.spark.createDataFrame(products_data, self.products_schema)
        categories_df = self.spark.createDataFrame(categories_data, self.categories_schema)
        product_category_links_df = self.spark.createDataFrame(product_category_links_data, self.product_category_links_schema)

        result_df = get_product_category_pairs_and_unassigned_products(
            products_df, categories_df, product_category_links_df
        )

        expected_data = [
            ("Product A", "Category X"),
            ("Product B", "Category Y")
        ]
        expected_df = self.spark.createDataFrame(expected_data, ["Имя продукта", "Имя категории"])

        self.assertDataFrameEquality(result_df, expected_df)

    def test_products_without_categories(self):
        products_data = [(1, "Product A"), (2, "Product B")]
        categories_data = [(101, "Category X")]
        product_category_links_data = [(1, 101)]

        products_df = self.spark.createDataFrame(products_data, self.products_schema)
        categories_df = self.spark.createDataFrame(categories_data, self.categories_schema)
        product_category_links_df = self.spark.createDataFrame(product_category_links_data, self.product_category_links_schema)

        result_df = get_product_category_pairs_and_unassigned_products(
            products_df, categories_df, product_category_links_df
        )

        expected_data = [
            ("Product A", "Category X"),
            ("Product B", None)
        ]
        expected_schema = StructType([
            StructField("Имя продукта", StringType(), True),
            StructField("Имя категории", StringType(), True)
        ])
        expected_df = self.spark.createDataFrame(expected_data, schema=expected_schema)

        self.assertDataFrameEquality(result_df, expected_df)

    def test_multiple_categories_per_product(self):
        products_data = [(1, "Product A")]
        categories_data = [(101, "Category X"), (102, "Category Y")]
        product_category_links_data = [(1, 101), (1, 102)]

        products_df = self.spark.createDataFrame(products_data, self.products_schema)
        categories_df = self.spark.createDataFrame(categories_data, self.categories_schema)
        product_category_links_df = self.spark.createDataFrame(product_category_links_data, self.product_category_links_schema)

        result_df = get_product_category_pairs_and_unassigned_products(
            products_df, categories_df, product_category_links_df
        )

        expected_data = [
            ("Product A", "Category X"),
            ("Product A", "Category Y")
        ]
        expected_df = self.spark.createDataFrame(expected_data, ["Имя продукта", "Имя категории"])

        self.assertDataFrameEquality(result_df.sort("Имя категории"), expected_df.sort("Имя категории"))

    def test_empty_inputs(self):
        products_data = []
        categories_data = []
        product_category_links_data = []

        products_df = self.spark.createDataFrame(products_data, self.products_schema)
        categories_df = self.spark.createDataFrame(categories_data, self.categories_schema)
        product_category_links_df = self.spark.createDataFrame(product_category_links_data, self.product_category_links_schema)

        result_df = get_product_category_pairs_and_unassigned_products(
            products_df, categories_df, product_category_links_df
        )

        expected_data = []
        expected_df = self.spark.createDataFrame(expected_data, ["Имя продукта", "Имя категории"])

        self.assertDataFrameEquality(result_df, expected_df)

    def test_no_categories_df(self):
        products_data = [(1, "Product A")]
        categories_data = []
        product_category_links_data = [(1, 101)]

        products_df = self.spark.createDataFrame(products_data, self.products_schema)
        categories_df = self.spark.createDataFrame(categories_data, self.categories_schema)
        product_category_links_df = self.spark.createDataFrame(product_category_links_data, self.product_category_links_schema)

        result_df = get_product_category_pairs_and_unassigned_products(
            products_df, categories_df, product_category_links_df
        )

        expected_data = [("Product A", None)]
        expected_schema = StructType([
            StructField("Имя продукта", StringType(), True),
            StructField("Имя категории", StringType(), True)
        ])
        expected_df = self.spark.createDataFrame(expected_data, schema=expected_schema)

        self.assertDataFrameEquality(result_df, expected_df)

    def test_no_product_category_links_df(self):
        products_data = [(1, "Product A"), (2, "Product B")]
        categories_data = [(101, "Category X")]
        product_category_links_data = []

        products_df = self.spark.createDataFrame(products_data, self.products_schema)
        categories_df = self.spark.createDataFrame(categories_data, self.categories_schema)
        product_category_links_df = self.spark.createDataFrame(product_category_links_data, self.product_category_links_schema)

        result_df = get_product_category_pairs_and_unassigned_products(
            products_df, categories_df, product_category_links_df
        )

        expected_data = [
            ("Product A", None),
            ("Product B", None)
        ]
        expected_df = self.spark.createDataFrame(expected_data, ["Имя продукта", "Имя категории"])

        self.assertDataFrameEquality(result_df, expected_df)

    def assertDataFrameEquality(self, actual_df, expected_df):
        self.assertEqual(actual_df.schema, expected_df.schema, "Схемы не равны")
        self.assertEqual(actual_df.count(), expected_df.count(), "Количество строк не равно")
        
        actual_rows = actual_df.collect()
        expected_rows = expected_df.collect()
        
        actual_rows_sorted = sorted(actual_rows)
        expected_rows_sorted = sorted(expected_rows)

        self.assertEqual(actual_rows_sorted, expected_rows_sorted, "Датафреймы не равны")

if __name__ == '__main__':
    unittest.main()
