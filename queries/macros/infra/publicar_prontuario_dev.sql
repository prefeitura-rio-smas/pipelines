{% macro esquema_publicacao_prontuario(colunas) -%}
    {% set esquema = [] %}
    {% for coluna in colunas %}
        {% do esquema.append([coluna.name, coluna.dtype, coluna.mode, esquema_publicacao_prontuario(coluna.fields)]) %}
    {% endfor %}
    {{ return(esquema) }}
{%- endmacro %}

{% macro publicar_prontuario_dev(schema_candidata, schema_destino='abordagem') %}
    {% set prefixo_ci = '^ci_prontuario_[a-z0-9_]+$' %}
    {% if target.database != 'rj-smas-dev' or target.name != 'dev'
        or not modules.re.match(prefixo_ci, schema_candidata)
        or (schema_destino != 'abordagem' and not modules.re.match(prefixo_ci, schema_destino))
        or schema_candidata == schema_destino %}
        {{ exceptions.raise_compiler_error('Use o target dev, uma candidata ci_prontuario_* e um destino distinto em rj-smas-dev.') }}
    {% endif %}

    {% set candidata = adapter.get_relation(database=target.database, schema=schema_candidata, identifier='prontuario_eletronico') %}
    {% set existente = adapter.get_relation(database=target.database, schema=schema_destino, identifier='prontuario_eletronico') %}
    {% if candidata is none or not candidata.is_table or (existente is not none and not existente.is_table) %}
        {{ exceptions.raise_compiler_error('A candidata deve existir como tabela e o destino deve ser uma tabela ou estar ausente.') }}
    {% endif %}

    {% set colunas = adapter.get_columns_in_relation(candidata) %}
    {% if existente is not none and esquema_publicacao_prontuario(colunas) != esquema_publicacao_prontuario(adapter.get_columns_in_relation(existente)) %}
        {{ exceptions.raise_compiler_error('A candidata apresenta esquema diferente do destino dev.') }}
    {% endif %}

    {% set destino = api.Relation.create(database=target.database, schema=schema_destino, identifier='prontuario_eletronico') %}
    {% set controle = api.Relation.create(database=target.database, schema=schema_destino, identifier='prontuario_eletronico_publicacao') %}
    {% set nomes = colunas | map(attribute='quoted') | list %}
    {% set atualizacoes = [] %}
    {% set valores = [] %}
    {% for nome in nomes %}
        {% if nome != '`id_usuario_unidade`' %}
            {% do atualizacoes.append(nome ~ ' = c.' ~ nome) %}
        {% endif %}
        {% do valores.append('c.' ~ nome) %}
    {% endfor %}

    {% set sql %}
        declare leitura_candidata timestamp default current_timestamp();
        declare criacao_candidata timestamp default (
            select creation_time
            from `rj-smas-dev.{{ schema_candidata }}.INFORMATION_SCHEMA.TABLES`
            where table_name = 'prontuario_eletronico'
        );
        declare versao_anterior timestamp default (
            select timestamp_millis(last_modified_time)
            from `rj-smas-dev.{{ schema_destino }}.__TABLES__`
            where table_id = 'prontuario_eletronico'
        );
        declare leitura_destino timestamp;
        declare backup string;
        declare linhas_alteradas int64 default 0;

        assert criacao_candidata is not null and (
            select count(*) > 0 and count(*) = count(distinct nullif(trim(id_usuario_unidade), ''))
            from {{ candidata }} for system_time as of leitura_candidata
        ) as 'Candidata vazia ou com chave inválida';

        create table if not exists {{ destino }} like {{ candidata }} options(expiration_timestamp=null);
        assert (
            select count(*) = count(distinct nullif(trim(id_usuario_unidade), '')) from {{ destino }}
        ) as 'Destino com chave inválida';

        create table if not exists {{ controle }} as
        select coalesce(versao_anterior, timestamp '1970-01-01 00:00:00+00') as ultima_criacao,
            cast(null as string) as ultimo_schema;

        assert (
            select count(*) = 1 and countif(ultima_criacao < criacao_candidata
                or (ultima_criacao = criacao_candidata and ultimo_schema = '{{ schema_candidata }}')) = 1
            from {{ controle }}
        ) as 'Candidata anterior à última publicação ou controle inválido';

        if exists (
            select 1 from {{ controle }}
            where ultima_criacao = criacao_candidata and ultimo_schema = '{{ schema_candidata }}'
        ) then
            assert not exists (
                select 1
                from {{ destino }} as d
                full join (
                    select * from {{ candidata }} for system_time as of leitura_candidata
                ) as c using (id_usuario_unidade)
                where to_json_string(d) is distinct from to_json_string(c)
            ) as 'A publicação diverge da candidata já promovida';
        else
            set leitura_destino = current_timestamp();
            set backup = format('rj-smas-dev.{{ schema_destino }}.prontuario_eletronico_pre_publicacao_%d',
                unix_micros(leitura_destino));

            execute immediate format('''
                create snapshot table `%s` clone {{ destino }} for system_time as of @instante
                options(expiration_timestamp=timestamp_add(current_timestamp(), interval 7 day))
            ''', backup) using leitura_destino as instante;

            begin transaction;
            update {{ controle }}
            set ultima_criacao = criacao_candidata, ultimo_schema = '{{ schema_candidata }}'
            where ultima_criacao < criacao_candidata;
            select if(@@row_count = 1, true, error('A publicação mudou durante a validação'));

            execute immediate format('''
                select if(not exists (
                    select 1
                    from {{ destino }} as d
                    full join `%s` as b using (id_usuario_unidade)
                    where to_json_string(d) is distinct from to_json_string(b)
                ), true, error('O destino mudou após o snapshot'))
            ''', backup);

            merge {{ destino }} as d
            using (select * from {{ candidata }} for system_time as of leitura_candidata) as c
            on d.id_usuario_unidade = c.id_usuario_unidade
            when matched and to_json_string(d) is distinct from to_json_string(c) then
                update set {{ atualizacoes | join(',\n                    ') }}
            when not matched then
                insert ({{ nomes | join(', ') }})
                values ({{ valores | join(', ') }})
            when not matched by source then delete;

            set linhas_alteradas = @@row_count;
            commit transaction;
        end if;

        select linhas_alteradas, backup;
    {% endset %}

    {% set resultado = run_query(sql) %}
    {% do log('Linhas alteradas no Prontuário dev: ' ~ resultado.rows[0][0], info=true) %}
    {% if resultado.rows[0][1] %}
        {% do log('Snapshot anterior: ' ~ resultado.rows[0][1], info=true) %}
    {% endif %}
{% endmacro %}
