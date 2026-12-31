# Capture download, Zeek log generation and classifier training. Included by the Makefile.

BASE_URL   := https://mcfp.felk.cvut.cz/publicDatasets
ZEEK_IMAGE ?= zeek/zeek:9.0.2
SHA256     := $(shell command -v sha256sum >/dev/null 2>&1 && echo sha256sum || echo shasum -a 256)

# $(call zeek,log folder,path to the capture)
define zeek
data/zeek/$(1)/conn.log: $(2)
	@mkdir -p $$(@D)
	@rm -f $$(@D)/*.log
	docker run --rm --user "$$$$(id -u):$$$$(id -g)" \
	  -v "$(CURDIR)/data:/data" -w /data/zeek/$(1) $(ZEEK_IMAGE) \
	  zeek -C -r /$(2) LogAscii::use_json=T
endef

# $(call download,capture folder,log folder,file,folder on the server,SHA-256)
define download
data/$(1)/$(3):
	@mkdir -p $$(@D)
	curl -fL --retry 3 -o $$@.part $(BASE_URL)/$(4)/$(3)
	@if [ -n "$(5)" ]; then echo "$(5)  $$@.part" | $(SHA256) -c -; \
	 else echo "No checksum: $$@"; fi
	@mv $$@.part $$@

$(call zeek,$(2),data/$(1)/$(3))
endef

# The same, and the capture is also merged into $(EVENTS)
define capture
LOGS  += data/zeek/$(2)/conn.log
CAPTURES += $(2)

$(call download,$(1),$(2),$(3),$(4),$(5))
endef

# ZLoader from malware-traffic-analysis.net, archives on that website have the password infected_YYYYMMDD
MTA_URL      := https://www.malware-traffic-analysis.net/2020/06/09
ZLOADER      := data/zloader/1/2020-06-09-ZLoader-infection-traffic.pcap
ZLOADER_HASH := 793ea427a54f87c55fba5eb1c0ce39559c48f38f7a5e8b74759c0d160b5d0252
$(ZLOADER):
	@mkdir -p $(@D)
	curl -fL --retry 3 -o $(@D)/archive.zip $(MTA_URL)/$(@F).zip
	unzip -o -j -P infected_20200609 $(@D)/archive.zip $(@F) -d $(@D)
	@echo "$(ZLOADER_HASH)  $@" | $(SHA256) -c -
	@touch $@
$(eval $(call zeek,zloader-1,$(ZLOADER)))

# Malicious: scenarios 1, 5, 8 and 12 from CTU-13
$(eval $(call capture,ctu13/1,1,botnet-capture-20110810-neris.pcap,CTU-Malware-Capture-Botnet-42,b89cd5931f62d87ceff266568c97c6e36e56dd0330813cacadbc14a6c5576a36))
$(eval $(call capture,ctu13/5,5,botnet-capture-20110815-fast-flux.pcap,CTU-Malware-Capture-Botnet-46,716f7c43df5df7dff5b14b0cbe4767ca85a656769864fa66b6eda59764316efc))
$(eval $(call capture,ctu13/8,8,botnet-capture-20110816-qvod.pcap,CTU-Malware-Capture-Botnet-49,cd84cb3737d5f33a27ca92388575ac674b6c95154b75d773127a52e0bb8ee996))
$(eval $(call capture,ctu13/12,12,botnet-capture-20110819-bot.pcap,CTU-Malware-Capture-Botnet-53,4c66deefb4530435c0c90de186c9350fa8b1ab8c3b8e6606c493e971796eaa9c))
# Benign traffic
$(eval $(call capture,normal/20,normal-20,2017-04-30_win-normal.pcap,CTU-Normal-20,c78a00728f115ab8fc495fd395894c43fd90cb61054eb9ef4f2d024658d5ffc5))
LOGS     += data/zeek/zloader-1/conn.log
CAPTURES += zloader-1

# The second benign capture (P2P) is evaluated separately; $(EVENTS) and the finished measurements do not change.
NORMAL        := normal-7
NORMAL_PCAP   := data/normal/7/2013-12-17_capture1.pcap
NORMAL_LOG    := data/zeek/$(NORMAL)/conn.log
NORMAL_EVENTS := data/replay/$(NORMAL)/events.jsonl
$(eval $(call download,normal/7,$(NORMAL),$(notdir $(NORMAL_PCAP)),CTU-Normal-7,9daf9c1746dae37a234bac32090e8bc925e837af78cfffc3b4cc7c46d901542b))

data: $(LOGS) $(NORMAL_LOG)

# Training data of the classifier: the Tranco list from a fixed day and a commit of the DGA repository
TRANCO_DATE := 2026-12-27
DGA_COMMIT  := 08700d0da1e2d9085e52d6fa4ade727580bd82ce
TRANCO      := data/dga/tranco-$(TRANCO_DATE)
DGA_REPO    := data/dga/dga-$(DGA_COMMIT).tar.gz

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
