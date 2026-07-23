# Local Results Summary

## Project Topic
Nighttime Noise and Sleep Environment in NYC

## Local Data Used
For the local Spark run, I used January 2024 data:
- NYC 311 noise complaints
- NYC yellow taxi trips
- NYC taxi zone lookup

## Data Size
The local run processed:
- 38,678 noise complaint records
- 2,964,624 taxi trip records
- 265 taxi zone records

## Main Question
Which NYC boroughs and nighttime hours show higher levels of possible sleep-disrupting noise, and how does that compare with late-night taxi activity?

## Main Result 1: Borough Patterns
Manhattan had the highest number of nighttime noise complaints with 4,979 complaints. Brooklyn was very close with 4,947 complaints. Queens had 3,486 complaints, Bronx had 3,440, and Staten Island had 340.

## Main Result 2: Hourly Patterns
The noisiest nighttime hours were 10 PM, 11 PM, and midnight. Complaints were highest at 10 PM with 3,481 complaints, followed by 11 PM with 3,451 complaints, and midnight with 3,173 complaints.

## Main Result 3: Noise Compared With Taxi Activity
Manhattan had both high noise complaints and very high taxi activity. Brooklyn had almost the same number of noise complaints as Manhattan, but much lower taxi activity. This suggests that nighttime noise is not only connected to taxi movement. Other factors like residential noise, parties, construction, and neighborhood activity may also matter.

## Preprocessing Already Done
The Spark script cleaned and prepared the data by:
- Converting dates and times into Spark timestamp/date/hour columns
- Filtering records to nighttime hours from 10 PM to 6 AM
- Filling missing borough values
- Removing invalid taxi trips with zero or negative fare amounts
- Removing invalid taxi trips with zero or unrealistic trip distances
- Creating distance bins for taxi trips
- Joining taxi trips with taxi zones to get borough names
- Joining hourly noise complaints with hourly taxi activity by borough, date, and hour

## Performance Tuning Already Done
The script used a broadcast join for the taxi zone lookup table because the zone table is very small compared with the taxi trip table.

## Limitation
This project does not directly measure sleep quality. It uses nighttime 311 noise complaints as a proxy for possible sleep disruption.
