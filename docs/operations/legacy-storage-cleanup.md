# Limpeza de payloads legados no Supabase Storage

O bucket `open-data` deve conter catálogos, manifests, relatórios e metadados compactos. Implementações antigas também publicaram cópias de ZIP, PDF, CSV e planilhas em caminhos `.../data/...`. O portal, a API e o SDK atuais usam os `source_url` oficiais dos manifests para downloads.

## Pré-requisito

A API do projeto precisa estar liberada. Durante a restrição `exceed_storage_size_quota`, até a listagem autenticada de objetos retorna HTTP 402 e a limpeza pela API não pode ser executada. No plano Free, a Supabase informa que o upgrade libera o serviço imediatamente; a outra opção é aguardar o próximo ciclo de cobrança. Consulte [Billing FAQ](https://supabase.com/docs/guides/platform/billing-faq).

## Procedimento

1. Instale as dependências com `make dev` e defina `SUPABASE_URL`, `SUPABASE_SERVICE_ROLE_KEY` e `SUPABASE_BUCKET_OPEN_DATA` em `.env`.
2. Execute `python scripts/cleanup_legacy_storage.py --inventory-file /tmp/forest-open-data-inventory.json` para listar os candidatos, auditar todos os campos dos JSONs publicados e salvar o inventário completo. O modo padrão é somente de leitura. O arquivo de inventário deve ter um nome novo a cada execução.
3. Revise os caminhos. O script seleciona objetos de datasets sob `data/`, arquivos ZIP, PDF, CSV, TXT e planilhas em outros caminhos de datasets, além de snapshots antigos de Notícias Agrícolas. Ele preserva manifests, catálogos, relatórios e caches de agregação.
4. O script lê os JSONs publicados e bloqueia a limpeza se algum deles ainda aponta para um candidato. Nesse caso, sincronize o dataset afetado com o runner atual, por exemplo `forest-pipelines sync inpe_bdqueimadas_focos`, e repita a auditoria. O runner atual descobre a URL oficial e não envia o payload ao Storage. Evite `--force` quando o runner indexa apenas um recorte recente, pois isso descartaria do manifest itens históricos não redescobertos nessa execução.
5. Após revisar a lista e o arquivo de inventário, execute `python scripts/cleanup_legacy_storage.py --apply --expected-count N --project-ref gioonfhbtrlqjrovqevz --inventory-file /tmp/forest-open-data-inventory.json`, substituindo `N` pela contagem do passo 2. O identificador do projeto precisa coincidir com `SUPABASE_URL`. Antes da exclusão, o script repete a auditoria e compara todos os caminhos e tamanhos dos candidatos com o inventário revisado. Qualquer diferença bloqueia a operação. A remoção usa a API oficial de Storage, em lotes, e termina com uma nova listagem.

A exclusão pela API é permanente. Nunca use `DELETE FROM storage.objects`: apagar somente a linha de metadados pode deixar o arquivo físico órfão e ainda sujeito à cobrança. Consulte [Delete Objects](https://supabase.com/docs/guides/storage/management/delete-objects) e [Storage Schema](https://supabase.com/docs/guides/storage/schema/design).

A métrica de cota é calculada como média de GB-horas no ciclo. Mesmo após a limpeza, a restrição pode persistir até o novo ciclo. Consulte [Manage Storage size usage](https://supabase.com/docs/guides/platform/manage-your-usage/storage-size).

Após a recuperação, `.github/workflows/weekly_sync.yml` atualiza semanalmente os manifests de focos e boletins INPE, os três datasets CVM com maiores cópias legadas e os catálogos. A mescla incremental preserva URLs oficiais históricas quando a execução usa um recorte recente.

## Execução de 2026-11-10

O projeto voltou a responder. O inventário do bucket `open-data` encontrou 344 objetos, dos quais 191 eram payloads legados ou snapshots antigos, totalizando 1.338,24 MiB. A auditoria dos JSONs publicados não encontrou referências a esses objetos. A API de Storage removeu os 191 candidatos e a listagem posterior confirmou 153 objetos preservados, 11,26 MiB informados pela listagem e nenhum candidato remanescente. Os dois catálogos, os manifests de amostra, o relatório publicado, as páginas `/open-data` e `/reports` e os endpoints de catálogo, fontes e itens responderam HTTP 200.

Os 187 links de itens nos 13 manifests associados aos prefixos limpos foram verificados: 180 responderam HTTP 200 e sete links oficiais de `ir.eia.gov` responderam HTTP 403 a requisições automatizadas. A página oficial da EIA continua publicando esses links. Eles não apontavam para cópias no Storage e precisam de uma análise separada de acessibilidade externa. A métrica de cobrança no painel pode levar algum tempo para refletir a redução de objetos.
