{% docs __overview__ %}
# Витрины интернет-магазина

Проект строит аналитический слой в Greenplum по схеме «звезда». Источник - сырые таблицы магазина в схеме raw.

Слои:
- staging (analytics_staging) - по одной модели на каждую таблицу источника;
- intermediate (analytics_intermediate) - соединения и агрегации;
- marts (analytics_marts) - факты fct_orders, fct_order_items и измерения dim_customers, dim_products, dim_dates.
{% enddocs %}

{% docs confirmed_order %}
Подтвержденная покупка - заказ со статусом paid, у которого есть хотя бы одна успешная оплата. Возврат оплатой не считается.
{% enddocs %}
