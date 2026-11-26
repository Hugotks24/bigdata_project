{# S3 prefix on Onyxia, local data/ folder otherwise (both relative to the repository root) #}
{% macro s3_root() -%}
  s3://{{ env_var('LAB_BUCKET_NAME', env_var('KUBERNETES_NAMESPACE', '')) }}/hf-models
{%- endmacro %}

{% macro raw_pages() -%}
  {%- if target.name == 'onyxia' -%}
    {{ s3_root() }}/bronze/ingest_date=*/page_*.json
  {%- else -%}
    data/raw/ingest_date=*/page_*.json
  {%- endif -%}
{%- endmacro %}

{% macro silver_file(name) -%}
  {{ layer_file('silver', name) }}
{%- endmacro %}

{% macro gold_file(name) -%}
  {{ layer_file('gold', name) }}
{%- endmacro %}

{% macro layer_file(layer, name) -%}
  {%- if target.name == 'onyxia' -%}
    {{ s3_root() }}/{{ layer }}/{{ name }}.parquet
  {%- else -%}
    data/{{ name }}.parquet
  {%- endif -%}
{%- endmacro %}
