# Aegean pilot: DPP VO of aircraft_1

| Folder / file | Content |
|---|---|
| `vo_aircraft_1/` | DPP VO of aircraft `aircraft_1`: `config.yaml`, `app_aircraft_1.py`, `td_aircraft_1.json` |
| `kafka/` | Separate Kafka instance for Aegean (same setup as `Adient-T4.2/kafka-tst`) |
| `docker-compose.yml` | The DPP VO (joins the Kafka network `aegean-kafka-net`) |
| `.env` | Kafka publisher password used by the DPP VO |

## What the DPP VO does

- Identifier (UniMaaS naming conventions): TD `id` `urn:unimaas:aegean:product:aircraft_1`, idShort `aircraft_1`.
  The runtime turns the TD title into the URL path `/aircraft-1`.
- Properties: the fields of the Aegean product definition, grouped as `product_model`, `registered_values`,
  `lifecycle`, `aircraft_attributes`, `digital_documentation`, `compliance_safety`, `operators_facilities`.
  Initial values are the `default` of each property in the TD.
- Lifecycle fields are updated through actions: `updateLocation`, `updateStatus`, `updateCondition`,
  `updateNumberOfUses` (flights performed) and `performMaintenance` (sets `lastMaintenanceDate`, date defaults to today).
- Every change of a property is published to Kafka topic `aegean-product-aircraft_1-updates` and sent to the
  DPP NGSI-LD bridge (`https://unimaas.odins.es/dpp/vo-wot-ngsi-ld/update/property`) with
  `product_id` `urn:ngsi-ld:Product:aircraft_1`.

## Start

```bash
cd /home/ubuntu/UniMaaS/Aegean-T4.2/kafka && docker compose up -d   # Kafka, Kafka UI (http://localhost:8189), ACLs
cd /home/ubuntu/UniMaaS/Aegean-T4.2 && docker compose up -d         # DPP VO
docker logs -f vo-aegean-aircraft-1
```

Stop with `docker compose down` in both folders (VOs first).

## Test

```bash
D=http://localhost:8091/aircraft-1
curl -s -X POST $D/action/getProductInfo -H 'Content-Type: application/json' -d '{"input":{}}' | jq
curl -s $D/property/lifecycle
curl -s -X POST $D/action/updateLocation -H 'Content-Type: application/json' -d '{"input":{"newLocation":"SKG Airport"}}'
curl -s -X POST $D/action/updateNumberOfUses -H 'Content-Type: application/json' -d '{"input":{"numberOfUses":1250}}'
curl -s -X POST $D/action/performMaintenance -H 'Content-Type: application/json' -d '{"input":{"taskID":"event_8539","date":"2026-11-18"}}'
```
