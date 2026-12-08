.PHONY: all crawl crawl-fis crawl-euris crawl-disk crawl-ivs process-ivs build-graphs merge-graphs schematize validate clean logs-dir download-bivas validate-bivas \
	schematize-dropins-fis-detailed schematize-dropins-fis-simplified schematize-dropins-euris download-reference \
	lock-validation-report lock-validation-pdf

# Default target
all: crawl build-graphs merge-graphs schematize validate

logs-dir:
	mkdir -p output/logs

# --- Crawling Steps ---
crawl: crawl-fis crawl-euris crawl-disk crawl-ivs

download-reference: reference/unlo-geocoded-v0.1.gpkg reference/DTV_shiptypes_database.json

reference/unlo-geocoded-v0.1.gpkg:
	mkdir -p reference
	@echo "Downloading Zenodo UN/LOCODE reference data..."
	curl -L "https://zenodo.org/records/11191511/files/unlo-geocoded-v0.1.gpkg?download=1" -o reference/unlo-geocoded-v0.1.gpkg
	@echo "Applying geocoding correction for NLNTJ to reference/unlo-geocoded-v0.1.gpkg..."
	uv run python -c '\
	import geopandas as gpd; \
	from shapely.geometry import Point; \
	df = gpd.read_file("reference/unlo-geocoded-v0.1.gpkg"); \
	df["key"] = df["country_code"] + df["location_code"]; \
	df.loc[df["key"] == "NLNTJ", "geometry"] = Point(3.7115, 51.6391); \
	df = df.drop(columns=["key"], errors="ignore"); \
	df.to_file("reference/unlo-geocoded-v0.1.gpkg", driver="GPKG")'

reference/DTV_shiptypes_database.json:
	mkdir -p reference
	@echo "Downloading DTV shiptypes database..."
	curl -L "https://raw.githubusercontent.com/SiggyF/digitaltwin-waterway/refs/heads/master/dtv_backend/data/DTV_shiptypes_database.json" -o reference/DTV_shiptypes_database.json

reference/Bivas.5.10.1.sqlite:
	mkdir -p reference
	@echo "Downloading BIVAS database from Google Drive..."
	uv run gdown 1s2QXcWnpUkALgF17zBKKv3j6ZVdKUXIP -O reference/BIVAS_v5.10.1.zip
	unzip -o reference/BIVAS_v5.10.1.zip -d reference/
	mv reference/Bivas.db reference/Bivas.5.10.1.sqlite
	@echo "BIVAS database ready at reference/Bivas.5.10.1.sqlite"

download-bivas: reference/Bivas.5.10.1.sqlite

output/fis-export/.fis_crawl_complete: logs-dir
	mkdir -p output/fis-export
	uv run scrapy crawl dataservice -L INFO 2>&1 | tee output/logs/crawl-fis.log
	@if [ ! -f output/fis-export/section.geoparquet ] || [ ! -f output/fis-export/sectionjunction.geoparquet ]; then \
		echo "FIS crawl incomplete: missing section or junction files"; exit 1; \
	fi
	touch $@

crawl-fis: output/fis-export/.fis_crawl_complete

output/euris-export/.euris_crawl_complete: logs-dir
	mkdir -p output/euris-export
	uv run scrapy crawl euris -L INFO 2>&1 | tee output/logs/crawl-euris.log
	@if ! ls output/euris-export/Node_*.geojson >/dev/null 2>&1 || ! ls output/euris-export/FairwaySection_*.geojson >/dev/null 2>&1; then \
		echo "EURIS crawl incomplete: missing Node or FairwaySection files"; exit 1; \
	fi
	touch $@

crawl-euris: output/euris-export/.euris_crawl_complete

crawl-disk: logs-dir
	uv run scrapy crawl disk -L INFO 2>&1 | tee output/logs/crawl-disk.log

crawl-ivs: logs-dir
	mkdir -p output/ivs-downloads
	uv run scrapy crawl ivs -L INFO 2>&1 | tee output/logs/crawl-ivs.log

process-ivs: logs-dir
	mkdir -p output/ivs-partitioned
	uv run python -m fis.cli ivs process --downloads-dir output/ivs-downloads --output-dir output/ivs-partitioned 2>&1 | tee output/logs/process-ivs.log


# --- Graph Building ---
build-graphs: build-fis-graph build-euris-graph

build-fis-graph: crawl-fis logs-dir
	uv run python -m fis.cli graph fis 2>&1 | tee output/logs/build-fis-graph.log
	uv run python -m fis.cli graph enrich-fis 2>&1 | tee output/logs/enrich-fis-graph.log

build-euris-graph: crawl-euris logs-dir
	uv run python -m fis.cli graph euris 2>&1 | tee output/logs/build-euris-graph.log
	uv run python -m fis.cli graph enrich-euris 2>&1 | tee output/logs/enrich-euris-graph.log

# --- Merging ---
merge-graphs: build-graphs logs-dir
	uv run python -m fis.cli graph merge 2>&1 | tee output/logs/merge-graphs.log

# --- Schematization ---
schematize: schematize-lock schematize-bridge integrate-complexes schematize-dropins

schematize-lock: crawl-fis logs-dir
	uv run python -m fis.cli lock schematize 2>&1 | tee output/logs/schematize-lock.log

schematize-bridge: crawl-fis logs-dir
	uv run python -m fis.cli bridge schematize 2>&1 | tee output/logs/schematize-bridge.log

integrate-complexes: schematize-lock schematize-bridge crawl-disk merge-graphs logs-dir
	uv run python -m fis.cli dropins integrate --base-graph output/merged-graph/graph.pickle 2>&1 | tee output/logs/integrate-complexes.log

schematize-dropins: schematize-dropins-fis-detailed schematize-dropins-fis-simplified schematize-dropins-euris

schematize-dropins-fis-detailed: integrate-complexes logs-dir
	uv run python -m fis.cli dropins schematize --source fis --mode detailed --integrated-json output/lock-integration/integrated_complexes.json --base-graph output/merged-graph/graph.pickle --output-dir output/dropins-fis-detailed 2>&1 | tee output/logs/schematize-dropins-fis-detailed.log

schematize-dropins-fis-simplified: integrate-complexes logs-dir
	uv run python -m fis.cli dropins schematize --source fis --mode simplified --integrated-json output/lock-integration/integrated_complexes.json --base-graph output/merged-graph/graph.pickle --output-dir output/dropins-fis-simplified 2>&1 | tee output/logs/schematize-dropins-fis-simplified.log

schematize-dropins-euris: crawl-euris logs-dir
	uv run python -m fis.cli dropins schematize --source euris --mode detailed --export-dir output/euris-export --output-dir output/dropins-euris-detailed 2>&1 | tee output/logs/schematize-dropins-euris.log

# --- Validation ---
validate: validate-fis validate-merged validate-bivas

validate-fis: build-fis-graph logs-dir
	uv run python -m fis.cli graph validate --graph output/fis-enriched/graph.pickle --schema config/schema.toml --output-file output/fis_validation_report.md 2>&1 | tee output/logs/validate-fis.log

validate-merged: merge-graphs logs-dir
	uv run python -m fis.cli graph validate --graph output/merged-graph/graph.pickle --schema config/schema.toml --output-file output/merged_validation_report.md 2>&1 | tee output/logs/validate-merged.log

FIS_ENRICHED = output/fis-enriched/edges.geoparquet

validate-bivas: reference/Bivas.5.10.1.sqlite crawl-fis crawl-euris logs-dir
	@if [ ! -f $(FIS_ENRICHED) ]; then \
		$(MAKE) build-fis-graph; \
	fi
	@echo "Running BIVAS network comparison..."
	uv run python scripts/bivas/compare_networks.py \
		--bivas-db reference/Bivas.5.10.1.sqlite \
		--bivas-version 5.10.1 \
		--fis-edges $(FIS_ENRICHED) \
		--fis-version $$(date +%Y%m%d) \
		--output-dir output/bivas-validation 2>&1 | tee output/logs/validate-bivas.log
	@echo "Running lock chamber consistency check..."
	uv run python scripts/lock_validation/lock_chamber_consistency.py \
		--output-dir output/bivas-validation 2>&1 | tee -a output/logs/validate-bivas.log


# --- Lock validation report ---
# Deel B: regenereer data-rapport (markdown + HTML)
lock-validation-report:
	uv run scripts/lock_validation/validate_lock_dimensions.py

# Deel A + Deel B → één PDF (vereist pandoc)
# Deel A = docs/werkwijze_sluiscontrole.md (methodiek, statisch)
# Deel B = output/lock-validation/lock_dimensions_validation_report.md (data-gegenereerd)
lock-validation-pdf: output/lock-validation/lock_dimensions_validation_report.md
	pandoc \
		docs/werkwijze_sluiscontrole.md \
		output/lock-validation/lock_dimensions_validation_report.md \
		--pdf-engine=xelatex \
		-H docs/pdf_header.tex \
		--toc \
		--toc-depth=2 \
		-V lang=nl \
		-V geometry:margin=2cm \
		-V fontsize=10pt \
		-o output/lock-validation/lock_validation_eindrapport.pdf
	@echo "PDF geschreven naar output/lock-validation/lock_validation_eindrapport.pdf"

# --- Utilities ---
clean:
	rm -rf output/
