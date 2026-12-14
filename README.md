# DS4300 Project 2 - ELT
#### Milo Leach, Anthony Tian

This repo contains our elt pipeline for project 2. 
It takes data from airbnb (listing and neighbourhood geo data), as well as Boston crime data, to answer questions about the impact of crime on airbnb listings. 
### How to run
- Make sure Docker Deskptop is installed and running
- run "docker compose up --build"
- First run takes about XXX

### Data loading
- Shared Data Folder: Not used, downlaods the data into data/ (gitignored) on the first run
- IMPORTANT NOTE: A new download gets fresh data, so counts make be slightly different from the report
- On compose, loadgen checks if the data is already present, if not the data is fetched from tis respective locations
- The data is then loaded into Floci emulated AWS services, RDS (postgres) fro the crime and listing data, and DocumentDB(MongoDB) for the neighbourhood geo data

### Extraction and transformation
- The data is loaded from the source systems and placed in Bozston/raw/\<dataset\>/\<date\> buckets, with a manifest detailing information about the raw data, and where it was loaded from. 
- The data is then pulled from the raw s3 buckets, celaned, and typed, before being loaded into iceberg tables (clean_listings.py, raw_to_silver.py)

### Curation and analysis
//TODO -Anthony

### Pipeline Order
loadgen → extract → clean → clean-crime → gold → serve → verify