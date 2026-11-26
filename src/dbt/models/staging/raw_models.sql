-- Typed read of the raw API pages, limited to the most recent snapshot.
with pages as (
    select *
    from read_json(
        '{{ raw_pages() }}',
        format = 'array',
        hive_partitioning = true,
        columns = {
            id: 'VARCHAR',
            author: 'VARCHAR',
            createdAt: 'TIMESTAMP',
            lastModified: 'TIMESTAMP',
            downloads: 'BIGINT',
            downloadsAllTime: 'BIGINT',
            likes: 'BIGINT',
            gated: 'JSON',
            pipeline_tag: 'VARCHAR',
            library_name: 'VARCHAR',
            tags: 'VARCHAR[]'
        }
    )
)

select *
from pages
qualify ingest_date = max(ingest_date) over ()
