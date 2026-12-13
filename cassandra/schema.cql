CREATE KEYSPACE IF NOT EXISTS paytanja
WITH replication = {'class': 'NetworkTopologyStrategy', 'dc_tanger': 1};

USE paytanja;

CREATE TABLE IF NOT EXISTS transactions_par_carte (
    carte_id      text,
    event_time    timestamp,
    tx_id         text,
    montant       double,
    ville         text,
    commercant_id text,
    PRIMARY KEY ((carte_id), event_time, tx_id)
) WITH CLUSTERING ORDER BY (event_time DESC, tx_id ASC);
