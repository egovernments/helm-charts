# HCM indexer

Use a dedicated DIGIT 3 Elasticsearch cluster. The mappings use index names such as `pgr-services` that also exist on DIGIT 2.

1. Set `configSync.repo` and `configSync.ref` to the HCMNXT repository and the reviewed revision.
2. Supply the `ssh` and `known_hosts` keys in the `git-creds` Secret.
3. Set `elasticsearch.host`, `elasticsearch.port` and `elasticsearch.scheme`.
4. Set `elasticsearch.existingSecret` to a Secret with `username` and `password` for the HCM writer.
5. Add `backend/egov-indexer/src/main/resources/config/persister.yml` to the HCM persister.

The first init container retrieves the mappings. The next runs Flyway. The application reads `local-setup/indexer/` through a read-only mount.
The chart keeps the reindex API internal. In Dev, enable `useHcmnxtImages` and promote matching application and database tags.
