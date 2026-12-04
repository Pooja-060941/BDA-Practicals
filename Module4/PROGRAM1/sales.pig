sales_data = LOAD 'sales.csv'
USING PigStorage(',')
AS (
    product_id:int,
    product_name:chararray,
    category:chararray,
    sales:int
);

filtered_sales = FILTER sales_data BY sales > 10000;

DUMP filtered_sales;
