from pyspark.sql import DataFrame
from pyspark.sql.functions import col, lit

def get_product_category_pairs_and_unassigned_products(
    products_df: DataFrame,
    categories_df: DataFrame,
    product_category_links_df: DataFrame
) -> DataFrame:
    
    if products_df.count() == 0 or categories_df.count() == 0:
        return _handle_empty_case(products_df)
    
    product_categories = (
        product_category_links_df
        .join(categories_df, on='category_id', how='inner')
        .select(['product_id', 'category_name'])
    )
    
    products_with_categories = (
        products_df
        .join(product_categories, on='product_id', how='inner')
        .select(['product_name', 'category_name'])
    )
    
    products_without_categories = (
        products_df
        .join(product_categories, on='product_id', how='left_anti')
        .withColumn('category_name', lit(None))
    )
    
    result_df = products_with_categories.unionByName(products_without_categories)
    
    return result_df

def _handle_empty_case(products_df: DataFrame) -> DataFrame:
    if products_df.count() == 0:
        return products_df.sparkSession.createDataFrame(
            [],
            schema="Имя продукта STRING, Имя категории STRING"
        )
    
    return (
        products_df
        .withColumn('category_name', lit(None))
        .select(['product_name', 'category_name'])
    )
