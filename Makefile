# Příprava dat, spuštění clusteru a přehrání logů do Kafky.
#   make help    přehled cílů
# Potřebuje: make, curl, Docker. Hotové soubory se znovu nevytvářejí.

BASE_URL   := https://mcfp.felk.cvut.cz/publicDatasets
ZEEK_IMAGE ?= zeek/zeek:9.0.2
COMPOSE    := docker compose -f deploy/docker-compose.yml
REPLAYER    = $(COMPOSE) run --rm --build
EVENTS     := data/replay/events.jsonl

# Přehrávání: make replay SPEED=0 ARGS="--late-share 0.05 --late-by 60"
SPEED      ?= 100
ARGS       ?=
SHA256     := $(shell command -v sha256sum >/dev/null 2>&1 && echo sha256sum || echo shasum -a 256)

.DEFAULT_GOAL := help
.DELETE_ON_ERROR:
.PHONY: help data pcap zeek up down events reset replay

# $(call zachyt,složka záchytu,složka logů,soubor,složka na serveru,SHA-256)
define zachyt
PCAPS += data/$(1)/$(3)
LOGS  += data/zeek/$(2)/conn.log
CAPTURES += $(2)

data/$(1)/$(3):
	@mkdir -p $$(@D)
	curl -fL --retry 3 -o $$@.part $(BASE_URL)/$(4)/$(3)
	@if [ -n "$(5)" ]; then echo "$(5)  $$@.part" | $(SHA256) -c -; \
	 else echo "Bez kontrolního součtu: $$@"; fi
	@mv $$@.part $$@

data/zeek/$(2)/conn.log: data/$(1)/$(3)
	@mkdir -p $$(@D)
	@rm -f $$(@D)/*.log
	docker run --rm --user "$$$$(id -u):$$$$(id -g)" \
	  -v "$(CURDIR)/data:/data" -w /data/zeek/$(2) $(ZEEK_IMAGE) \
	  zeek -C -r /data/$(1)/$(3) LogAscii::use_json=T
endef

# Škodlivé: scénáře 1, 5, 8 a 12 z CTU-13
$(eval $(call zachyt,ctu13/1,1,botnet-capture-20110810-neris.pcap,CTU-Malware-Capture-Botnet-42,b89cd5931f62d87ceff266568c97c6e36e56dd0330813cacadbc14a6c5576a36))
$(eval $(call zachyt,ctu13/5,5,botnet-capture-20110815-fast-flux.pcap,CTU-Malware-Capture-Botnet-46,716f7c43df5df7dff5b14b0cbe4767ca85a656769864fa66b6eda59764316efc))
$(eval $(call zachyt,ctu13/8,8,botnet-capture-20110816-qvod.pcap,CTU-Malware-Capture-Botnet-49,cd84cb3737d5f33a27ca92388575ac674b6c95154b75d773127a52e0bb8ee996))
$(eval $(call zachyt,ctu13/12,12,botnet-capture-20110819-bot.pcap,CTU-Malware-Capture-Botnet-53,4c66deefb4530435c0c90de186c9350fa8b1ab8c3b8e6606c493e971796eaa9c))
# Běžný provoz
$(eval $(call zachyt,normal/20,normal-20,2017-04-30_win-normal.pcap,CTU-Normal-20,c78a00728f115ab8fc495fd395894c43fd90cb61054eb9ef4f2d024658d5ffc5))

help:
	@echo "make data   stáhne záchyty a vygeneruje Zeek logy"
	@echo "make pcap   jen stáhne záchyty do data/"
	@echo "make zeek   vygeneruje logy do data/zeek/ (chybějící záchyty stáhne)"
	@echo "make up     spustí Kafku a Flink"
	@echo "make down   zastaví je"
	@echo "make events sloučí logy do $(EVENTS)"
	@echo "make replay přehraje události do Kafky (SPEED=100, ARGS=...)"
	@echo "make reset  vyprázdní topicy před dalším přehráním"

data: zeek
pcap: $(PCAPS)
zeek: $(LOGS)

up:
	$(COMPOSE) up -d --build
down:
	$(COMPOSE) down

events: $(EVENTS)
$(EVENTS): $(LOGS) replayer/replay.py
	$(REPLAYER) --user "$$(id -u):$$(id -g)" replayer prepare $(CAPTURES)

reset:
	$(REPLAYER) replayer reset
replay: $(EVENTS)
	$(REPLAYER) replayer send --speed $(SPEED) $(ARGS)
