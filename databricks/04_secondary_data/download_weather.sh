#!/usr/bin/env bash
# Downloads the 37 NOAA GHCN-Daily airport station files used in 04_secondary_weather.
# Run on your laptop:  bash download_weather.sh   -> creates ./weather/<STATION>.csv
# Then upload every file in ./weather to /Volumes/<catalog>/<schema>/raw/weather/ in Databricks.
set -euo pipefail
mkdir -p weather
BASE="https://www.ncei.noaa.gov/data/global-historical-climatology-network-daily/access"
STATIONS="USW00013874 USW00003927 USW00003017 USW00094846 USW00013881 USW00023174 USW00023169
USW00023183 USW00012815 USW00024233 USW00012960 USW00014732 USW00094847 USW00014922 USW00014734
USW00023234 USW00014739 USW00094789 USW00024127 USW00012839 USW00012849 USW00093721 USW00023188
USW00013743 USW00013739 USW00012842 USW00013897 USW00013904 USW00014819 USW00093738 USW00012918
USW00013960 USW00024229 USW00013994 USW00012916 USW00012921 USW00013722"
for s in $STATIONS; do
  echo "downloading $s"
  curl -sSf -o "weather/$s.full.csv" "$BASE/$s.csv"
  # Each file holds the station's whole history (decades). Keep the header plus Dec 2023 - Dec 2024
  # so the upload is a few MB instead of hundreds.
  awk -F'","' 'NR==1 || $2 ~ /^(2024|2023-12)/' "weather/$s.full.csv" > "weather/$s.csv"
  rm "weather/$s.full.csv"
  sleep 1   # be polite to NOAA
done
echo "done: $(ls weather | wc -l) files in ./weather"
