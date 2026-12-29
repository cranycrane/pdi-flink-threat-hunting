# Threat hunting nad síťovou telemetrií ve Flinku

Projekt do předmětu PDI podle [zadání](https://github.com/rysavy-ondrej/pdi-projects/blob/main/2026/03-flink-cep-threat-hunting.md). Hledá v Zeek logech tři vzory chování (beaconing, DNS→TLS na podezřelou doménu, skenování) proudově ve Flinku a výsledky porovnává s dávkou ve Sparku.

## Stav

- [ ] Nasazení: Kafka, JobManager, dva TaskManagery (připraveno, zbývá ověřit)
- [x] První verze vzorů ve Flink SQL
- [x] Stažení dat a generování Zeek logů (`make data`)
- [ ] Druhý běžný záchyt
- [ ] Replayer do Kafky
- [ ] DGA klasifikátor a skórovací úloha
- [ ] DNS→TLS ve FlinkCEP (Java)
- [ ] Referenční dávka ve Sparku a porovnání
- [ ] Experimenty a grafy

## Spuštění

Potřebuješ Docker s Compose.

```sh
docker compose -f deploy/docker-compose.yml up -d --build
```

Flink UI běží na <http://localhost:8081>, Kafka je z hostitele dostupná na `localhost:9094`.

Interaktivní SQL klient s připravenými tabulkami:

```sh
docker compose -f deploy/docker-compose.yml exec jobmanager \
  ./bin/sql-client.sh -i /opt/flink-sql/00_tables.sql
```

Do klienta pak vlož dotaz z `flink-sql/`. Bez replayeru jsou topicy prázdné, takže dotazy zatím nic nevrátí.

## Formát zpráv

Replayer převádí Zeek záznamy na JSON s těmito poli. Klíčem zprávy je `orig_h`, `ts` je čas v sekundách.

| Topic | Pole |
| --- | --- |
| `conn` | `ts`, `orig_h`, `resp_h`, `resp_p`, `conn_state` |
| `dns` | `ts`, `orig_h`, `query`, `answers` |
| `ssl` | `ts`, `orig_h`, `resp_h`, `server_name` |
| `dns-scored` | pole z `dns` a `score` |

## Struktura

| Cesta | Obsah |
| --- | --- |
| `Makefile` | Stažení dat a generování Zeek logů |
| `deploy/` | Docker Compose a obraz Flinku s konektorem pro Kafku |
| `flink-sql/` | Definice tabulek a vzory v SQL |
| `data/` | Záchyty a logy, mimo Git |

## Data

Záchyty se do Gitu neukládají. Stáhne je a Zeekem zpracuje jeden příkaz (asi 650 MB, potřebuje `make`, `curl` a Docker):

```sh
make data
```

Záchyty skončí v `data/`, logy v `data/zeek/`. Hotové soubory se znovu nestahují.

| Logy v `data/zeek/` | Zdroj | Obsah | Staženo |
| --- | --- | --- | --- |
| `1` | [CTU-13, scénář 1](https://mcfp.felk.cvut.cz/publicDatasets/CTU-Malware-Capture-Botnet-42/) | Neris: beaconing, spam | 2026-12-29 |
| `5` | [CTU-13, scénář 5](https://mcfp.felk.cvut.cz/publicDatasets/CTU-Malware-Capture-Botnet-46/) | Podezřelé domény, HTTP | 2026-12-29 |
| `8` | [CTU-13, scénář 8](https://mcfp.felk.cvut.cz/publicDatasets/CTU-Malware-Capture-Botnet-49/) | Qvod: skenování portu 135, beaconing | 2026-12-29 |
| `12` | [CTU-13, scénář 12](https://mcfp.felk.cvut.cz/publicDatasets/CTU-Malware-Capture-Botnet-53/) | Pravidelná spojení | 2026-12-29 |
| `normal-20` | [CTU-Normal-20](https://mcfp.felk.cvut.cz/publicDatasets/CTU-Normal-20/) | Běžný provoz z Windows, hodně HTTPS | 2026-12-29 |

Časy v `normal-20` začínají u nuly (rok 1970), proto se při slučování záchytů posouvají o konstantu.

Záchyty obsahují skutečný provoz malwaru. Zpracovávej je jen v kontejneru nebo virtuálním stroji a necommituj je.
