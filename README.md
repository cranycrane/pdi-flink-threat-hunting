# Threat hunting nad síťovou telemetrií ve Flinku

Projekt do předmětu PDI podle [zadání](https://github.com/rysavy-ondrej/pdi-projects/blob/main/2026/03-flink-cep-threat-hunting.md). Hledá v Zeek logech tři vzory chování (beaconing, DNS→TLS na podezřelou doménu, skenování) proudově ve Flinku a výsledky porovnává s dávkou ve Sparku.

## Stav

- [x] Nasazení: Kafka, JobManager, dva TaskManagery
- [x] První verze vzorů ve Flink SQL
- [x] Stažení dat a generování Zeek logů (`make data`)
- [ ] Druhý běžný záchyt
- [x] Replayer do Kafky
- [x] DGA klasifikátor (`make model`)
- [ ] Skórování DNS dotazů ve Flinku (napsané, zbývá ověřit v Dockeru)
- [ ] DNS→TLS ve FlinkCEP (napsané, zbývá ověřit v Dockeru)
- [ ] Referenční dávka ve Sparku a porovnání
- [ ] Experimenty a grafy

## Spuštění

Potřebuješ `make`, `curl`, `unzip` a Docker s Compose. `make help` vypíše všechny příkazy.

```sh
make data     # stáhne záchyty a vygeneruje Zeek logy
make up       # spustí Kafku a Flink
make reset    # vyprázdní topicy
make replay   # přehraje logy do Kafky, 100× zrychleně (asi 12 minut)
```

Flink UI běží na <http://localhost:8081>, Kafka je z hostitele dostupná na `localhost:9094`.

## Vzory

`make sql` otevře SQL klienta s připravenými tabulkami. Do něj vlož dotaz z `flink-sql/`:

| Vzor | SQL | FlinkCEP |
| --- | --- | --- |
| Skenování | `scan.sql` | |
| Beaconing | `beaconing.sql` | |
| DNS→TLS na podezřelou doménu | `dns_tls.sql` | `make cep` |
| DNS→libovolné spojení na podezřelou doménu | `dns_conn.sql` | `make cep PATTERN=dns_conn` |

Úloha FlinkCEP běží na pozadí a nálezy zapisuje do topicu `alerts`. V SQL klientovi je ukáže `SELECT * FROM alerts;`. Čte stejný pohled jako SQL varianta a po shodě pokračuje za poslední událostí (`SKIP PAST LAST ROW`), takže se obě liší jen samotným hledáním vzoru.

Skóre domény počítá funkce `dga_score` v Javě. Je v Javě, protože Python UDF nelze volat uvnitř `MATCH_RECOGNIZE` a PyFlink nemá hotový balíček pro Linux na ARM. Shoda s Pythonem se kontroluje při každém sestavení obrazu.

### Syntetické události

DNS dotaz na DGA doménu s následným TLS se ve skutečných záchytech nenašel. Replayer proto do běžného provozu `normal-20` přidává 40 označených případů (`capture` = `synthetic`, servery z rozsahu 203.0.113.0/24). 20 z nich se má najít, 20 je záměrně nesprávných: pozdní TLS, chybějící spojení, neexistující doména a běžná doména. Seznam i s očekávaným výsledkem je v `data/replay/synthetic.csv`.

## Přehrávání

`make events` sloučí všechny záchyty do `data/replay/events.jsonl`, seřazeného podle času události. Ze stejného souboru čte i dávka ve Sparku, takže obě větve mají totožný vstup. Úpravy oproti původním logům:

- **Čas:** každý záchyt je posunutý o konstantu tak, aby začínal 2026-01-01 00:00 UTC. Intervaly uvnitř záchytu se nemění.
- **Adresy:** místní adresy jsou přečíslované podle záchytu, protože infikovaný počítač má ve všech scénářích CTU-13 stejnou IP. `147.32.84.165` ze scénáře 8 je `10.8.84.165`, běžný provoz `normal-20` má síť `10.120.0.0/16`. Převod je v `data/replay/ip_map.csv`.
- **Dohledání:** `capture` a `uid` vedou zpět k řádku v `data/zeek/<capture>/`.

| Příklad | Co udělá |
| --- | --- |
| `make replay SPEED=0` | pošle vše bez čekání |
| `make replay ARGS="--captures 8 normal-20"` | přehraje jen vybrané záchyty |
| `make replay ARGS="--ooo-share 0.1 --ooo-max 5"` | 10 % událostí opozdí o 0 až 5 s |
| `make replay ARGS="--late-share 0.05 --late-by 60"` | 5 % událostí opozdí o 60 s, tedy za watermark (10 s) |

Zpoždění se počítá v čase záznamu a mění jen okamžik odeslání, ne `ts`. Náhoda je daná parametrem `--seed`. Na konci přehrávání dostane každá partition značku (`capture` = `end`), která posune watermark a uzavře poslední okna.

## Formát zpráv

Zprávy jsou v JSON, klíčem je `orig_h`, `ts` je čas události v sekundách. Kromě `alerts` všechny obsahují i `capture`, `uid` a `delay` (přidané zpoždění v sekundách).

| Topic | Pole |
| --- | --- |
| `conn` | `ts`, `orig_h`, `resp_h`, `resp_p`, `proto`, `conn_state`, `orig_bytes` |
| `dns` | `ts`, `orig_h`, `query`, `answers` |
| `ssl` | `ts`, `orig_h`, `resp_h`, `server_name` |
| `alerts` | `pattern`, `engine`, `client`, `server_ip`, `domain`, `score`, `dns_ts`, `conn_ts` |

## Klasifikátor DGA

Logistická regrese nad dvojicemi a trojicemi znaků, doplněná o délku jména. Hodnotí jen registrovatelnou část domény bez koncovky, takže náhodné subdomény CDN nevadí. Doména se skóre nad 0,9 je podezřelá.

```sh
make model
```

Příkaz stáhne data v pevných verzích (Tranco z 2026-12-27, [ukázkové domény DGA](https://github.com/baderj/domain_generation_algorithms) z konkrétního commitu) a zapíše `dga/model.json` a `dga/metrics.json`. Soubory `suffixes.txt` a `examples.csv` slouží funkci v Javě. Čtvrtina rodin DGA se používá jen k testu a měří úspěšnost na neznámém malwaru. Varianta n-gramů byla vybraná podle stejného testu na menších datech, výsledky proto mohou být mírně optimistické.

Omezení: domény složené ze skutečných slov (například rodina suppobox) model nepozná. Stejně tak náhodná jména pod dynamickým DNS, protože se hodnotí jen jméno poskytovatele.

## Struktura

| Cesta | Obsah |
| --- | --- |
| `Makefile` | Příkazy pro přípravu dat, spuštění a vzory |
| `replayer/` | Sloučení logů a jejich přehrání do Kafky |
| `deploy/` | Docker Compose a obraz Flinku s konektorem pro Kafku |
| `dga/` | Trénink klasifikátoru, model a jeho metriky |
| `flink-java/` | Funkce `dga_score` a vzor ve FlinkCEP |
| `flink-sql/` | Definice tabulek a vzory v SQL |
| `data/` | Záchyty a logy, mimo Git |

## Data

Záchyty se do Gitu neukládají. Stáhne je a Zeekem zpracuje jeden příkaz (asi 650 MB, potřebuje `make`, `curl`, `unzip` a Docker):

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
| `zloader-1` | [malware-traffic-analysis.net, 2020-06-09](https://www.malware-traffic-analysis.net/2020/06/09/index.html) | ZLoader: spojení na DGA doménu, HTTP | 2026-12-29 |
| `normal-20` | [CTU-Normal-20](https://mcfp.felk.cvut.cz/publicDatasets/CTU-Normal-20/) | Běžný provoz z Windows, hodně HTTPS | 2026-12-29 |

Časy v `normal-20` začínají u nuly (rok 1970), proto se při slučování záchytů posouvají o konstantu.

Domény ZLoaderu se nepoužívají při tréninku klasifikátoru, aby na nich šla poctivě ověřit detekce.

Záchyty obsahují skutečný provoz malwaru. Zpracovávej je jen v kontejneru nebo virtuálním stroji a necommituj je.
