# Threat hunting nad síťovou telemetrií ve Flinku

Projekt do předmětu PDI podle [zadání](https://github.com/rysavy-ondrej/pdi-projects/blob/main/2026/03-flink-cep-threat-hunting.md). Hledá v Zeek logech tři vzory chování (beaconing, DNS→TLS na podezřelou doménu, skenování) proudově ve Flinku a výsledky porovnává s dávkou ve Sparku.

## Stav

- [x] Nasazení: Kafka, JobManager, dva TaskManagery
- [x] První verze vzorů ve Flink SQL
- [x] Stažení dat a generování Zeek logů (`make data`)
- [x] Druhý běžný záchyt
- [x] Replayer do Kafky
- [x] DGA klasifikátor (`make model`)
- [x] Skórování DNS dotazů ve Flinku
- [x] DNS→TLS ve FlinkCEP
- [x] Porovnání nálezů Flinku s dávkou
- [x] Referenční dávka ve Sparku
- [x] Experiment se zpožděnými událostmi
- [x] Experiment s výkonem
- [x] Experiment s velikostí stavu
- [x] Technická zpráva (`report/report.pdf`, anglicky)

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

Každý vzor v SQL je jeden dotaz ve složce `flink-sql/`:

| Vzor | SQL | FlinkCEP |
| --- | --- | --- |
| Horizontální sken | `scan_horizontal.sql` | |
| Vertikální sken | `scan_vertical.sql` | |
| Beaconing | `beaconing.sql` | |
| DNS→TLS na podezřelou doménu | `dns_tls.sql` | `make cep` |
| DNS→libovolné spojení na podezřelou doménu | `dns_conn.sql` | `make cep PATTERN=dns_conn` |

- `make detect` spustí všechny vzory v SQL na pozadí, `make detect PATTERNS=beaconing` jen vybrané.
- `make sql` otevře SQL klienta. Dotaz ze souboru v něm jde pustit přímo, uložené nálezy ukáže `SELECT * FROM alerts;`. Nové nálezy se v něm objeví až po checkpointu, tedy po 30 s.
- `make alerts` vypisuje nálezy hned, jak přicházejí do Kafky.

SQL i FlinkCEP zapisují nálezy do topicu `alerts`. CEP čte stejný pohled jako SQL varianta a po shodě pokračuje za poslední událostí (`SKIP PAST LAST ROW`), takže se obě liší jen samotným hledáním vzoru.

Skóre domény počítá funkce `dga_score` v Javě. Je v Javě, protože Python UDF nelze volat uvnitř `MATCH_RECOGNIZE` a PyFlink nemá hotový balíček pro Linux na ARM. Shoda s Pythonem se kontroluje při každém sestavení obrazu.

### Syntetické události

DNS dotaz na DGA doménu s následným TLS se ve skutečných záchytech nenašel. Replayer proto do běžného provozu `normal-20` přidává 40 označených případů (`capture` = `synthetic`, servery z rozsahu 203.0.113.0/24). 20 z nich se má najít, 20 je záměrně nesprávných: pozdní TLS, chybějící spojení, neexistující doména a běžná doména. Seznam i s očekávaným výsledkem je v `data/replay/synthetic.csv`.

## Porovnání s dávkou

Referenční výsledky počítá Spark nad celým souborem `events.jsonl` najednou, s nezávisle napsanými vzory a stejným modelem DGA.

```sh
make batch                    # results/expected.csv
make reset
make replay SPEED=0
make detect
make cep
make cep PATTERN=dns_conn
make compare                  # results/correctness.csv
```

`make compare` stáhne nálezy z Kafky a pro každý vzor vypíše precision a recall vůči dávce, dvěma způsoby:

- **Přesná shoda:** stejný klient, cíl, port i časový interval. U oken se počítá každé okno zvlášť.
- **Incidenty:** překrývající se nálezy téhož klienta, cíle a portu se spojí a stačí, když se překrývají s incidentem z dávky.

Před porovnáním spusť každý vzor jen jednou, jinak se nálezy zdvojí (sloupec `dupl.`). Precision a recall měří shodu s dávkou, ne to, jestli je nález opravdu malware. To ověřují syntetické případy, které skript vyhodnotí zvlášť.

### Druhý běžný záchyt

```sh
make normal   # results/correctness_normal-7.csv
```

Stáhne CTU-Normal-7 (P2P provoz z Linuxu), vytvoří z něj samostatný `data/replay/normal-7/events.jsonl` a porovná všechny vzory s dávkou. Hlavní `events.jsonl` se nemění, ostatní experimenty proto platí dál. Příkaz vyprázdní topicy v Kafce a zruší běžící úlohy Flinku.

Flink i dávka našly shodně 65 oken beaconingu, tedy 15 dvojic počítačů, a u ostatních vzorů nic. Jsou to plané poplachy: P2P klient se svým protějškům ozývá zhruba jednou za minutu.

## Experiment: zpožděné události

```sh
make experiment-disorder QUICK=1   # zkouška, dva běhy
make experiment-disorder           # celé měření, 45 běhů
```

Mění se podíl zpřeházených a pozdních událostí a to, jak dlouho na ně Flink čeká (watermark 10, 30 a 90 s). Každá kombinace běží třikrát s jiným výběrem událostí. Měří se chybějící, přebývající a zdvojené nálezy vůči dávce (`results/expected_2h.csv`, vznikne příkazem `make batch HOURS=2`) a zpoždění nálezu.

- Přehrávají se první 2 hodiny záznamu 100× zrychleně. Přerušené měření po novém spuštění pokračuje.
- Zpoždění nálezu je v čase záznamu: od konce okna, u DNS vzorů od spojení, do zápisu do Kafky. Režie Flinku se zrychlením násobí, 10 ms skutečného času je v grafu 1 s.
- Docker na Macu za běhu srovnává systémové hodiny. Měření s tím počítá a posun vypíše u každého běhu.
- Flink proto při měření posouvá watermark a odesílá data každých 5 ms místo výchozích 200 a 100 ms.

Před měřením (a po každém restartu Flinku) proběhne zahřívací běh, který se nezapočítává: čerstvě spuštěný Flink je pomalejší a zkreslil by zpoždění.

Výsledky jsou v `results/`: `disorder.csv` (jednotlivé běhy), `disorder_summary.csv` (průměry a směrodatné odchylky), `disorder_recall.png`, `disorder_delay.png` a `disorder_environment.txt` (hardware a nastavení).

## Experiment: výkon

```sh
make experiment-performance QUICK=1   # zkouška, šest nejnáročnějších běhů a odhad celkové doby
make experiment-performance           # celé měření, 90 běhů, asi hodina
```

Každý vzor běží sám a každé měření se třikrát opakuje. Provoz se namnoží tak, že každá kopie jsou stejné události od jiných klientů. Kopie se neovlivňují, takže se u každého běhu dá ověřit, že Flink našel přesně tolik co dávka.

- **Propustnost:** v Kafce je předem připravených 30 kopií prvních 2 hodin (1,7 milionu událostí). Úloha je zpracuje naplno a skončí. Propustnost (sloupec `throughput`) je rychlost mezi prvním a posledním nálezem, tedy bez několika sekund rozjezdu, a počítají se jen události z topiců, které vzor čte. Rychlost včetně rozjezdu je ve sloupci `total_throughput`. Mění se paralelita 1 a 4.
- **Latence:** události chodí 15 sekund stálou rychlostí 5 nebo 45 tisíc za sekundu. Latence je skutečný čas od odeslání události, po které watermark dovolí nález uzavřít, do zápisu nálezu do Kafky. Samotné čekání na opožděné události v ní tedy není.
- Beaconing si pamatuje poslední čas pro každou dvojici klient a cíl a při skenování jich vznikají statisíce. S výchozí pamětí Flinku (384 MB pro stav) při 100 kopiích selhal, TaskManagery proto mají 2200 MB. Experiment se zpožděnými událostmi běžel ještě s výchozí pamětí.
- U každého běhu se zapíše i využití procesoru, jeho okamžitá rychlost a přesuny do swapu, ať jdou poznat rušené běhy. Na Macu měření čeká, dokud není připojená nabíječka a vypnutý režim nízké spotřeby.
- Prvních 5 sekund každého běhu se do latence nepočítá. Kafka, Flink i odesílání dat sdílejí jeden počítač, výsledky proto platí jen pro srovnání vzorů mezi sebou.

Výsledky jsou v `results/`: `performance_max.csv` a `performance_rate.csv` (jednotlivé běhy), `performance_summary.csv`, `performance_throughput.png`, `performance_latency.png` a `performance_environment.txt`.

## Experiment: velikost stavu

```sh
make experiment-state   # 27 běhů, asi 20 minut
```

Mění se délka časového okna vzoru. Události chodí stálou rychlostí 15 tisíc za sekundu, za 12 sekund tedy projdou 2 hodiny záznamu. Flink každou sekundu uloží úplný checkpoint a z jeho REST rozhraní se čte velikost stavu a trvání. První 3 sekundy se nepočítají. Každé měření se třikrát opakuje, u jiných než výchozích oken se nálezy s dávkou neporovnávají.

Výsledky jsou v `results/`: `state.csv` (jednotlivé běhy), `state_summary.csv`, `state.png` a `state_environment.txt`.

## Přehrávání

`make events` sloučí všechny záchyty do `data/replay/events.jsonl`, seřazeného podle času události. Ze stejného souboru čte i dávka ve Sparku, takže obě větve mají totožný vstup. Úpravy oproti původním logům:

- **Čas:** každý záchyt je posunutý o konstantu tak, aby začínal 2026-01-01 00:00 UTC. Intervaly uvnitř záchytu se nemění.
- **Adresy:** místní adresy jsou přečíslované podle záchytu, protože infikovaný počítač má ve všech scénářích CTU-13 stejnou IP. `147.32.84.165` ze scénáře 8 je `10.8.84.165`, běžný provoz `normal-20` má síť `10.120.0.0/16`. Převod je v `data/replay/ip_map.csv`.
- **Dohledání:** `capture` a `uid` vedou zpět k řádku v `data/zeek/<capture>/`.

| Příklad | Co udělá |
| --- | --- |
| `make replay SPEED=0` | pošle vše bez čekání |
| `make replay ARGS="--hours 2"` | přehraje jen první 2 hodiny |
| `make replay ARGS="--captures 8 normal-20"` | přehraje jen vybrané záchyty |
| `make replay ARGS="--ooo-share 0.1 --ooo-max 5"` | 10 % událostí opozdí o 0 až 5 s |
| `make replay ARGS="--late-share 0.05 --late-by 60"` | 5 % událostí opozdí o 60 s, tedy za watermark (10 s) |

Zpoždění se počítá v čase záznamu a mění jen okamžik odeslání, ne `ts`. Náhoda je daná parametrem `--seed`.

Watermark ve Flinku je nejmenší čas přes všechny partitions, takže by ho zastavila každá, která zrovna nemá data. Replayer proto do všech partitions posílá každých 30 s času záznamu prázdnou zprávu (`capture` = `heartbeat`). Pohledy `conn_log`, `dns_log` a `ssl_log` ji odfiltrují. Častější řešení `table.exec.source.idle-timeout` se neosvědčilo. Při prvním měření v Kafce s ním vzoru dns_conn v SQL chybělo 5 z 31 nálezů, všechny z jedné partition. Nejspíš ji Flink při velké zátěži označil za nečinnou a její události zahodil jako pozdní.

## Formát zpráv

Zprávy jsou v JSON, klíčem je `orig_h`, `ts` je čas události v sekundách. Kromě `alerts` všechny obsahují i `capture`, `uid` a `delay` (přidané zpoždění v sekundách).

| Topic | Pole |
| --- | --- |
| `conn` | `ts`, `orig_h`, `resp_h`, `resp_p`, `proto`, `conn_state`, `orig_bytes` |
| `dns` | `ts`, `orig_h`, `query`, `answers` |
| `ssl` | `ts`, `orig_h`, `resp_h`, `server_name` |
| `alerts` | `pattern`, `engine`, `client`, `target`, `port`, `domain`, `score`, `start_ts`, `end_ts` |

V `alerts` znamená `score` podle vzoru počet cílů nebo portů (sken), variační koeficient (beaconing) nebo skóre DGA (DNS vzory). `start_ts` a `end_ts` jsou hranice okna, u DNS vzorů čas dotazu a spojení.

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
| `replayer/` | Sloučení logů, jejich přehrání do Kafky a porovnání nálezů |
| `deploy/` | Docker Compose a obraz Flinku s konektorem pro Kafku |
| `dga/` | Trénink klasifikátoru, model a jeho metriky |
| `report/` | Technická zpráva v Typstu, šablona [Arkheion](https://typst.app/universe/package/arkheion) (`make report`) |
| `experiments/` | Skripty měření a grafů |
| `batch/` | Referenční dávka ve Sparku |
| `results/` | Referenční nálezy a výsledky měření |
| `flink-java/` | Funkce `dga_score` a vzor ve FlinkCEP |
| `flink-sql/` | Definice tabulek a vzory v SQL |
| `data/` | Záchyty a logy, mimo Git |

## Data

Záchyty se do Gitu neukládají. Stáhne je a Zeekem zpracuje jeden příkaz (asi 1 GB, potřebuje `make`, `curl`, `unzip` a Docker):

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
| `normal-7` | [CTU-Normal-7](https://mcfp.felk.cvut.cz/publicDatasets/CTU-Normal-7/) | Běžný P2P provoz z Linuxu, vyhodnocuje se zvlášť | 2026-12-31 |

Časy v `normal-20` začínají u nuly (rok 1970), proto se při slučování záchytů posouvají o konstantu.

Domény ZLoaderu se nepoužívají při tréninku klasifikátoru, aby na nich šla poctivě ověřit detekce.

Záchyty obsahují skutečný provoz malwaru. Zpracovávej je jen v kontejneru nebo virtuálním stroji a necommituj je.
