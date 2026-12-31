# Příprava dat, spuštění clusteru a přehrání logů do Kafky.
#   make help    přehled cílů
# Potřebuje: make, curl, unzip, Docker. Hotové soubory se znovu nevytvářejí.

BASE_URL   := https://mcfp.felk.cvut.cz/publicDatasets
ZEEK_IMAGE ?= zeek/zeek:9.0.2
COMPOSE    := docker compose -f deploy/docker-compose.yml
REPLAYER    = $(COMPOSE) run --rm --build
EVENTS     := data/replay/events.jsonl

# Trénovací data klasifikátoru: seznam Tranco z pevného dne a commit repozitáře DGA
TRANCO_DATE := 2026-12-27
DGA_COMMIT  := 08700d0da1e2d9085e52d6fa4ade727580bd82ce
TRANCO      := data/dga/tranco-$(TRANCO_DATE)
DGA_REPO    := data/dga/dga-$(DGA_COMMIT).tar.gz

# Přehrávání: make replay SPEED=0 ARGS="--late-share 0.05 --late-by 60"
SPEED      ?= 100
ARGS       ?=
PATTERN    ?= dns_tls
PATTERNS   ?= scan_horizontal scan_vertical beaconing dns_tls dns_conn
SHA256     := $(shell command -v sha256sum >/dev/null 2>&1 && echo sha256sum || echo shasum -a 256)

.DEFAULT_GOAL := help
.DELETE_ON_ERROR:
.PHONY: help data pcap zeek up down sql alerts detect cep events reset replay batch compare experiment-disorder experiment-performance experiment-state normal report model

# $(call zeek,složka logů,cesta k záchytu)
define zeek
data/zeek/$(1)/conn.log: $(2)
	@mkdir -p $$(@D)
	@rm -f $$(@D)/*.log
	docker run --rm --user "$$$$(id -u):$$$$(id -g)" \
	  -v "$(CURDIR)/data:/data" -w /data/zeek/$(1) $(ZEEK_IMAGE) \
	  zeek -C -r /$(2) LogAscii::use_json=T
endef

# $(call stazeni,složka záchytu,složka logů,soubor,složka na serveru,SHA-256)
define stazeni
data/$(1)/$(3):
	@mkdir -p $$(@D)
	curl -fL --retry 3 -o $$@.part $(BASE_URL)/$(4)/$(3)
	@if [ -n "$(5)" ]; then echo "$(5)  $$@.part" | $(SHA256) -c -; \
	 else echo "Bez kontrolního součtu: $$@"; fi
	@mv $$@.part $$@

$(call zeek,$(2),data/$(1)/$(3))
endef

# Totéž a záchyt se navíc sloučí do $(EVENTS)
define zachyt
PCAPS += data/$(1)/$(3)
LOGS  += data/zeek/$(2)/conn.log
CAPTURES += $(2)

$(call stazeni,$(1),$(2),$(3),$(4),$(5))
endef

# ZLoader z malware-traffic-analysis.net, archiv na tom webu má heslo infected_RRRRMMDD
MTA_URL      := https://www.malware-traffic-analysis.net/2020/06/09
ZLOADER      := data/zloader/1/2020-06-09-ZLoader-infection-traffic.pcap
ZLOADER_HASH := 793ea427a54f87c55fba5eb1c0ce39559c48f38f7a5e8b74759c0d160b5d0252
$(ZLOADER):
	@mkdir -p $(@D)
	curl -fL --retry 3 -o $(@D)/archiv.zip $(MTA_URL)/$(@F).zip
	unzip -o -j -P infected_20200609 $(@D)/archiv.zip $(@F) -d $(@D)
	@echo "$(ZLOADER_HASH)  $@" | $(SHA256) -c -
	@touch $@
$(eval $(call zeek,zloader-1,$(ZLOADER)))

# Škodlivé: scénáře 1, 5, 8 a 12 z CTU-13
$(eval $(call zachyt,ctu13/1,1,botnet-capture-20110810-neris.pcap,CTU-Malware-Capture-Botnet-42,b89cd5931f62d87ceff266568c97c6e36e56dd0330813cacadbc14a6c5576a36))
$(eval $(call zachyt,ctu13/5,5,botnet-capture-20110815-fast-flux.pcap,CTU-Malware-Capture-Botnet-46,716f7c43df5df7dff5b14b0cbe4767ca85a656769864fa66b6eda59764316efc))
$(eval $(call zachyt,ctu13/8,8,botnet-capture-20110816-qvod.pcap,CTU-Malware-Capture-Botnet-49,cd84cb3737d5f33a27ca92388575ac674b6c95154b75d773127a52e0bb8ee996))
$(eval $(call zachyt,ctu13/12,12,botnet-capture-20110819-bot.pcap,CTU-Malware-Capture-Botnet-53,4c66deefb4530435c0c90de186c9350fa8b1ab8c3b8e6606c493e971796eaa9c))
# Běžný provoz
$(eval $(call zachyt,normal/20,normal-20,2017-04-30_win-normal.pcap,CTU-Normal-20,c78a00728f115ab8fc495fd395894c43fd90cb61054eb9ef4f2d024658d5ffc5))
PCAPS    += $(ZLOADER)
LOGS     += data/zeek/zloader-1/conn.log
CAPTURES += zloader-1

# Druhý běžný záchyt (P2P) se vyhodnocuje zvlášť, $(EVENTS) a hotová měření se tím nemění.
NORMAL        := normal-7
NORMAL_PCAP   := data/normal/7/2013-12-17_capture1.pcap
NORMAL_LOG    := data/zeek/$(NORMAL)/conn.log
NORMAL_EVENTS := data/replay/$(NORMAL)/events.jsonl
$(eval $(call stazeni,normal/7,$(NORMAL),$(notdir $(NORMAL_PCAP)),CTU-Normal-7,9daf9c1746dae37a234bac32090e8bc925e837af78cfffc3b4cc7c46d901542b))

help:
	@echo "make data   stáhne záchyty a vygeneruje Zeek logy"
	@echo "make pcap   jen stáhne záchyty do data/"
	@echo "make zeek   vygeneruje logy do data/zeek/ (chybějící záchyty stáhne)"
	@echo "make up     spustí Kafku a Flink"
	@echo "make down   zastaví je"
	@echo "make sql    otevře SQL klienta s připravenými tabulkami"
	@echo "make alerts vypisuje nálezy, jak přicházejí do Kafky"
	@echo "make detect spustí všechny vzory v SQL na pozadí (PATTERNS=...)"
	@echo "make cep    spustí vzor ve FlinkCEP (PATTERN=dns_tls nebo dns_conn)"
	@echo "make events sloučí logy do $(EVENTS)"
	@echo "make replay přehraje události do Kafky (SPEED=100, ARGS=...)"
	@echo "make reset  vyprázdní topicy před dalším přehráním"
	@echo "make batch  spočítá referenční výsledky ve Sparku"
	@echo "make compare porovná nálezy Flinku s dávkou"
	@echo "make experiment-disorder  vliv pozdních událostí, asi 2,5 h (QUICK=1 jen zkouška)"
	@echo "make experiment-performance  propustnost a latence vzorů, asi 1 h (QUICK=1 jen zkouška)"
	@echo "make experiment-state  velikost stavu podle délky okna, asi 20 min"
	@echo "make normal  porovná s dávkou i druhý běžný záchyt (stáhne asi 400 MB)"
	@echo "make report  sestaví technickou zprávu do report/report.pdf"
	@echo "make model  natrénuje klasifikátor DGA (hotový model je v Gitu)"

data: zeek
pcap: $(PCAPS) $(NORMAL_PCAP)
zeek: $(LOGS) $(NORMAL_LOG)

up:
	$(COMPOSE) up -d --build
down:
	$(COMPOSE) down

sql:
	$(COMPOSE) exec jobmanager ./bin/sql-client.sh -i /opt/flink-sql/tables.sql
# SELECT v SQL klientovi ukazuje nové nálezy až po checkpointu, tohle hned.
alerts:
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic alerts --from-beginning
detect:
	$(COMPOSE) exec jobmanager sh /opt/flink-sql/submit.sh sql $(PATTERNS)
cep:
	$(COMPOSE) exec jobmanager sh /opt/flink-sql/submit.sh cep $(PATTERN)

events: $(EVENTS)
$(EVENTS): $(LOGS) replayer/replay.py
	$(REPLAYER) --no-deps --user "$$(id -u):$$(id -g)" replayer prepare $(CAPTURES) --synthetic

reset:
	$(REPLAYER) replayer reset
replay: $(EVENTS)
	$(REPLAYER) replayer send --speed $(SPEED) $(ARGS)

batch: $(EVENTS)
	@mkdir -p results
	$(COMPOSE) run --rm --build batch $(if $(HOURS),--hours $(HOURS) --out /results/expected_$(HOURS)h.csv)
compare:
	@mkdir -p results
	$(REPLAYER) --entrypoint python replayer /app/compare.py collect
	$(REPLAYER) --no-deps --entrypoint python replayer /app/compare.py report

experiment-disorder: $(EVENTS) up
	bash experiments/disorder.sh $(if $(QUICK),quick)
experiment-performance: $(EVENTS) up
	bash experiments/performance.sh $(if $(QUICK),quick)
experiment-state: $(EVENTS) up
	bash experiments/state.sh

$(NORMAL_EVENTS): $(NORMAL_LOG)
	$(REPLAYER) --no-deps --user "$$(id -u):$$(id -g)" replayer prepare $(NORMAL) --out /data/replay/$(NORMAL)
normal: $(NORMAL_EVENTS) up
	bash experiments/normal.sh $(NORMAL)

# Zpráva v Typstu; použije nainstalovaný typst, jinak obraz v Dockeru. Šablonu si stáhne sama.
TYPST := $(shell command -v typst || echo "docker run --rm --entrypoint typst -v \"$(CURDIR):/work\" -w /work ghcr.io/typst/typst:0.13.1")
report:
	$(TYPST) compile --root . report/main.typ report/report.pdf

$(TRANCO):
	@mkdir -p $(@D)
	curl -fL --retry 3 -o $@.id "https://tranco-list.eu/daily_list_id?date=$(TRANCO_DATE)&subdomains=false"
	curl -fL --retry 3 -o $@.part "https://tranco-list.eu/download_daily/$$(cat $@.id)" || \
	  curl -fL --retry 3 -o $@.part "https://tranco-list.eu/download/$$(cat $@.id)/1000000"
	@mv $@.part $@
$(DGA_REPO):
	@mkdir -p $(@D)
	curl -fL --retry 3 -o $@.part https://github.com/baderj/domain_generation_algorithms/archive/$(DGA_COMMIT).tar.gz
	@mv $@.part $@
model: $(TRANCO) $(DGA_REPO)
	docker build -t pdi-dga dga
	docker run --rm --user "$$(id -u):$$(id -g)" -v "$(CURDIR)/data/dga:/data:ro" -v "$(CURDIR)/dga:/out" \
	  pdi-dga --tranco /data/$(notdir $(TRANCO)) --dga /data/$(notdir $(DGA_REPO)) --out /out \
	  --source "Tranco $$(cat $(TRANCO).id) ($(TRANCO_DATE)), baderj $(DGA_COMMIT)"
