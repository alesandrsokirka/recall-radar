{% test dbt_single_row(model) %}
select 1 from (select count(*) as n from {{ model }}) where n <> 1
{% endtest %}
