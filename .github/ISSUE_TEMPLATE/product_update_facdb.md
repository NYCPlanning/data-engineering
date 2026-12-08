---
 name: "Product Update: FacDB"
 about: "Product Update: FacDB"
 title: "{{ env.VERSION }} FacDB Update"
 labels: 'data update'
---

# FacDB Source Data Updates

Like most of our data products, source data must be archived in edm-recipes before FacDB is run. As there are are many source datasets with varied update processes, this issue template should be opened to track progress towards updating all source data

**All source data listed is to be uploaded as .csv files**

## Scraped by ingest

- [ ] bpl_libraries
      Source: Scraped from BPL website
      Source url: https://www.bklynlibrary.org/locations/json
- [ ] nypl_libraries
      Source: Scrape from NYPL website
      Source url: https://www.nypl.org/locations/list
- [ ] uscourts_courts
      Source: Built by hand from the federal court finder (see `ingest_templates/uscourts_courts.yml`)
      Source url: https://www.uscourts.gov/federal-court-finder/find
- [ ] dcp_colp
      Source: Bytes
      Source url: https://www1.nyc.gov/site/planning/data-maps/open-data.page#city_facilities
      Need to specify version when archiving the data (check on the website for date last updated).
- [ ] nysoasas_programs
      Source: Scraped from OASAS website
      Source url: https://webapps.oasas.ny.gov/providerDirectory/index.cfm?search_type=2
      Need to set version to today’s date as DD-Mon-YY. Example: 13-Nov-20

## Source data from OpenData portals

To see if a dataset needs to be uploaded, check date last updated in open data/bytes against the latest version in edm-recipes.

- [ ] dca_operatingbusinesses https://data.cityofnewyork.us/Business/Legally-Operating-Businesses/w7w3-xahh
- [ ] dcp_facilities_with_unmapped https://www1.nyc.gov/site/planning/data-maps/open-data/dwn-selfac.page
- [ ] dcla_culturalinstitutions https://data.cityofnewyork.us/Recreation/DCLA-Cultural-Organizations/u35m-9t32
- [ ] dfta_contracts https://data.cityofnewyork.us/Social-Services/Department-for-the-Aging-NYC-Aging-All-Contracted-/cqc8-am9x
      NOTE: `providertype` column has two types of meal categories. One of them, **CITY MEALS ADMINISTRATIVE SERVICES CONTRACTS**, should only have one record (city meals). If there are more records in this category, need to revise code in `dfta_contracts.sql`.
- [ ] doe_busroutesgarages https://data.cityofnewyork.us/Transportation/Routes/8yac-vygm

- [ ] dot_pedplazas https://data.cityofnewyork.us/Transportation/Routes/k5k6-6jex

- [ ] sca_enrollment_capacity https://data.cityofnewyork.us/Education/Enrollment-Capacity-And-Utilization-Reports-Target/8b9a-pywy
- [ ] dohmh_childcare https://data.cityofnewyork.us/d/gy3q-4tzp
- [ ] nysocfs_childcare https://data.ny.gov/d/cb42-qumz
- [ ] dohmh_daycare (camps only, source stopped updating in 2023-04) https://data.cityofnewyork.us/Health/DOHMH-Childcare-Center-Inspections/dsg6-ifza
- [ ] dpr_parksproperties https://nycopendata.socrata.com/Recreation/Parks-Properties/enfh-gkve
      NOTE: DPR open data table URLs are not consistent. Be sure to double-check before running from the recipes app.
- [ ] dsny_specialwastedrop https://data.cityofnewyork.us/Environment/DSNY-Special-Waste-Drop-off-Sites/242c-ru4i
- [ ] dsny_donatenycdirectory https://data.cityofnewyork.us/Environment/DSNY-DonateNYC-Directory/gkgs-za6m
- [ ] dsny_leafdrop https://data.cityofnewyork.us/Environment/Leaf-Drop-Off-Locations-in-NYC/8i9k-4gi5
- [ ] dsny_fooddrop https://data.cityofnewyork.us/Environment/Food-Scrap-Drop-Off-Locations-in-NYC/if26-z6xq
- [ ] dsny_electronicsdrop https://data.cityofnewyork.us/Environment/Electronics-Drop-Off-Locations-in-NYC/wshr-5vic
- [ ] fdny_firehouses https://data.cityofnewyork.us/Public-Safety/FDNY-Firehouse-Listing/hc8x-tcnd
- [ ] hra_jobcenters https://data.cityofnewyork.us/Business/Directory-Of-Job-Centers/9d9t-bmk7
- [ ] hra_medicaid https://data.cityofnewyork.us/City-Government/Medicaid-Offices/ibs4-k445
- [ ] hra_snapcenters https://data.cityofnewyork.us/Social-Services/Directory-of-SNAP-Centers/tc6u-8rnp
- [ ] moeo_socialservicesitelocations https://data.cityofnewyork.us/City-Government/Verified-Locations-for-NYC-City-Funded-Social-Serv/2bvn-ky2h
- [ ] nycha_communitycenters https://data.cityofnewyork.us/Social-Services/Directory-of-NYCHA-Community-Facilities/crns-fw6u
- [ ] nycha_policeservice https://data.cityofnewyork.us/Housing-Development/NYCHA-PSA-Police-Service-Areas-/72wx-vdjr
      NOTE: this data is shown as a map on the website.
- [ ] nysdec_solidwaste https://data.ny.gov/Energy-Environment/Solid-Waste-Management-Facilities/2fni-raj8
- [ ] nysdoh_healthfacilities https://health.data.ny.gov/Health/Health-Facility-General-Information/vn5v-hh5r
- [ ] nysdoh_nursinghomes https://health.data.ny.gov/Health/Nursing-Home-Weekly-Bed-Census-Last-Submission/izta-vnpq
- [ ] nysed_nonpublicenrollment http://www.p12.nysed.gov/irs/statistics/nonpublic/
- [ ] nysomh_mentalhealth https://data.ny.gov/Human-Services/Local-Mental-Health-Programs/6nvr-tbv8
- [ ] nysopwdd_providers https://data.ny.gov/Human-Services/Directory-of-Developmental-Disabilities-Service-Pr/ieqx-cqyk
- [ ] nysparks_historicplaces https://data.ny.gov/Recreation/National-Register-of-Historic-Places/iisn-hnyv
- [ ] nysparks_parks https://data.ny.gov/Recreation/State-Park-Facility-Points/9uuk-x7vh
- [ ] qpl_libraries https://data.cityofnewyork.us/Education/Queens-Library-Branches/kh3d-xhq7
- [ ] sbs_workforce1 https://data.cityofnewyork.us/dataset/Center-Service-Locations/6smc-7mk6
- [ ] usdot_airports https://geodata.bts.gov/datasets/aviation-facilities/explore?location=50.755910%2C-117.686932%2C22.58&showTable=true
      Ingest extracts from a different link. This one is a reference for the last updated date.
- [ ] usace_docks https://services7.arcgis.com/n1YM8pTrFmm7L4hs/ArcGIS/rest/services/Docks/FeatureServer/0
- [ ] nysdec_lands https://data.gis.ny.gov/datasets/84b4cce8a8974c31a1c5584540f3aaae_0/about
- [ ] usnps_parks https://public-nps.opendata.arcgis.com/datasets/nps::nps-boundary-1/about

## Manually check data for updates

The source datasets don't currently provide an API or export option on their websites. The data engineering team initially created the datasets and continues to maintain them internally, relying on the information available on the websites. Also, the source data websites don't report date updated as neatly as the open datasets, have to look at data itself.

- [ ] fbop_corrections https://www.bop.gov/locations/list.jsp
      When searching by state, there should be 5 NY prisons, 3 of which are in NYC (Brooklyn/New York)
- [ ] nycdoc_corrections https://www1.nyc.gov/site/doc/about/facilities-locations.page
      Source: NYCDOC locations directory
- [ ] nycourts_courts http://www.nycourts.gov/courts/nyc/criminal/generalinfo.shtml#BRONX_COUNTY
- [ ] nysdoccs_corrections https://doccs.ny.gov/find-facility
      Hand check for 1 facility in queens, 1 facility in Manhattan, 0 in the other 3 boros. Only look at the correctional facility locations, not the offices.

## Manual download

**`TODO`**: see respective `ingest_templates/` for details

- [ ] doe_lcgms https://data.cityofnewyork.us/Education/LCGMS-DOE-School-Information-Report/3bkj-34v2
- [ ] foodbankny_foodbanks http://www.foodbanknyc.org/get-help/
- [ ] nysed_activeinstitutions https://eservices.nysed.gov/sedreports/list?id=1

### Will receive via email or FTP

- [ ] acs_facilities (ACS's buildings list, uploaded to edm-private)
- [ ] dohmh_facilities (DOHMH's buildings from AIMS, uploaded to edm-private)
- [ ] dot_facilities (DOT's facilities portfolio, uploaded to edm-private)
- [ ] hra_facilities (HRA's buildings from AIMS, uploaded to edm-private)
- [ ] omb_aims_buildings (`buildings.csv` from the omb-aims repo, with condition scores, uploaded to edm-private)
- [ ] dot_bridgehouses (only used for bridge house locations)
- [ ] doe_universalprek (https://maps.nyc.gov/prek/data/pka/pka.csv)
- [ ] dsny_facilities (DSNY's agency facility inventory, uploaded to edm-private)

## Last step

- [ ] dcp*pops
      Source: Download from POPs app, available on DCP Commons. Be sure to only take the public version.
      \_Be sure to do this source last, as the OpenData release of POPs needs to be in sync*
