# Dataset Size

> **Snapshot as of November 23, 2026.** These numbers are a point-in-time view generated from S3 `metadata.index.json` and `data.index.json` records, with S3 tar archive object bytes from the same audit. Daily scraping adds new judgments continuously, so the totals below will drift.

> Orders that forbid publication are withheld and removed from the dataset, so some totals below include orders that are no longer available. Current withheld counts per court and year are in `metadata/withheld/withheld.json`. See [Withheld judgments](README.md#withheld-judgments).

## Totals

| | |
|---|---:|
| Judgments/PDFs | **19,431,500** |
| Metadata records | **19,608,378** |
| Total archive size | **1,463.86 GiB** (1.43 TiB) |
| Courts | **25** |
| Benches | **45** |
| Years covered | **1950-2026** |
| Year with highest volume | **2025** (209.78 GiB, 1,994,900 PDFs) |
| Court with highest volume | **Bombay High Court** (`27~1`, 83.80 GiB, 2,355,411 PDFs) |

## By Court

| Code | Court | PDFs | Metadata | Size (GiB) |
|---|---|---:|---:|---:|
| 27~1 | Bombay High Court | 2,355,411 | 2,462,054 | 83.80 |
| 9~13 | Allahabad High Court | 2,291,742 | 2,313,726 | 142.61 |
| 3~22 | High Court of Punjab and Haryana | 1,880,608 | 1,881,381 | 158.98 |
| 33~10 | Madras High Court | 1,769,152 | 1,776,843 | 147.83 |
| 10~8 | Patna High Court | 1,741,087 | 1,741,077 | 94.01 |
| 8~9 | High Court of Rajasthan | 1,109,565 | 1,109,882 | 74.21 |
| 36~29 | High Court for State of Telangana | 1,047,959 | 1,049,053 | 125.73 |
| 32~4 | High Court of Kerala | 1,036,248 | 1,036,256 | 78.70 |
| 29~3 | High Court of Karnataka | 993,684 | 993,219 | 74.73 |
| 21~11 | High Court of Orissa | 824,422 | 822,680 | 83.77 |
| 23~23 | High Court of Madhya Pradesh | 650,724 | 693,419 | 42.46 |
| 22~18 | High Court of Chhattisgarh | 581,142 | 581,014 | 65.89 |
| 20~7 | High Court of Jharkhand | 468,210 | 468,132 | 35.82 |
| 19~16 | Calcutta High Court | 443,679 | 443,137 | 31.39 |
| 24~17 | High Court of Gujarat | 425,753 | 425,740 | 22.81 |
| 7~26 | High Court of Delhi | 422,302 | 421,905 | 43.77 |
| 28~2 | High Court of Andhra Pradesh | 333,070 | 332,319 | 73.65 |
| 18~6 | Gauhati High Court | 329,811 | 330,031 | 20.76 |
| 2~5 | High Court of Himachal Pradesh | 301,413 | 301,187 | 25.52 |
| 5~15 | High Court of Uttarakhand | 238,787 | 238,780 | 9.11 |
| 1~12 | High Court of Jammu and Kashmir | 117,897 | 117,726 | 18.63 |
| 16~20 | High Court of Tripura | 33,945 | 33,941 | 4.05 |
| 14~25 | High Court of Manipur | 19,279 | 19,266 | 3.25 |
| 17~21 | High Court of Meghalaya | 13,143 | 13,143 | 1.69 |
| 11~24 | High Court of Sikkim | 2,467 | 2,467 | 0.70 |

## By Year

Years below 1 GiB are omitted for brevity.

| Year | PDFs | Metadata | Size (GiB) |
|---:|---:|---:|---:|
| 2004 | 50,480 | 50,484 | 2.02 |
| 2005 | 102,846 | 102,851 | 3.46 |
| 2006 | 128,547 | 128,569 | 5.30 |
| 2007 | 195,969 | 196,063 | 10.54 |
| 2008 | 270,565 | 270,674 | 12.83 |
| 2009 | 338,012 | 338,338 | 17.33 |
| 2010 | 405,387 | 405,587 | 23.42 |
| 2011 | 469,313 | 469,588 | 30.10 |
| 2012 | 553,977 | 554,434 | 30.93 |
| 2013 | 600,297 | 600,448 | 31.49 |
| 2014 | 674,107 | 674,148 | 35.55 |
| 2015 | 799,216 | 799,262 | 40.37 |
| 2016 | 864,948 | 865,163 | 42.20 |
| 2017 | 878,738 | 878,759 | 46.86 |
| 2018 | 1,250,603 | 1,252,039 | 70.18 |
| 2019 | 1,337,232 | 1,337,386 | 80.37 |
| 2020 | 837,364 | 837,711 | 58.44 |
| 2021 | 1,208,973 | 1,211,102 | 91.11 |
| 2022 | 1,724,132 | 1,729,349 | 137.97 |
| 2023 | 1,794,579 | 1,812,758 | 149.34 |
| 2024 | 1,705,167 | 1,762,781 | 164.28 |
| 2025 | 1,994,900 | 2,064,140 | 209.78 |
| 2026 | 1,173,881 | 1,194,268 | 167.87 |
