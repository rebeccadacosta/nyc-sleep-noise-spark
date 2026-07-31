# Final Zone-Focused Results Summary

## Project Title

Nighttime Noise and Taxi-Zone Activity in NYC

## Updated Focus

The project was narrowed based on professor feedback. Instead of only studying broad borough-level nighttime noise patterns, the final version uses the NYC taxi zone lookup dataset to focus the analysis on specific high-activity taxi zones.

The project still uses 311 noise complaints as a proxy for possible sleep disruption, but the taxi zone dataset helps make the study more focused.

## Datasets Used

The final local version uses:

- NYC 311 noise complaints from January 2024
- NYC yellow taxi trips from January 2024
- NYC taxi zone lookup data

## Raw Dataset Sizes

The raw local datasets contained:

- 38,678 NYC 311 noise complaint records
- 2,964,624 yellow taxi trip records
- 265 taxi zone lookup records

## Cleaned Nighttime Dataset Sizes

After filtering to nighttime hours from 10 PM to 6 AM:

- 17,195 nighttime 311 noise complaint records
- 459,249 nighttime yellow taxi trip records

## Main Outputs Created

The final Spark script created these output tables:

- top_nighttime_taxi_zones
- focused_zone_summary
- focused_zone_noise_summary
- top_noise_descriptors
- sleep_window_summary

## Main Result 1: Top Nighttime Taxi Zones

The top nighttime taxi zones included:

- JFK Airport: 30,433 nighttime taxi trips
- East Village: 28,051
- West Village: 24,925
- Times Sq/Theatre District: 20,296
- Clinton East: 20,239

This shows that late-night activity is concentrated in airport zones, nightlife areas, and dense Manhattan zones.

## Main Result 2: Focused Manhattan Taxi Zones

The focused analysis narrowed the study to these Manhattan taxi zones:

- Times Sq/Theatre District
- Penn Station/Madison Sq West
- Midtown Center
- Upper East Side South
- Upper East Side North

Among these focused zones, Times Sq/Theatre District had the highest nighttime taxi activity with 20,296 trips.

## Main Result 3: Sleep Window Patterns

The project grouped nighttime hours into sleep windows:

- late_evening: 10 PM to 11 PM
- after_midnight: 12 AM to 2 AM
- early_morning: 3 AM to 5 AM

The late evening window had the strongest activity in the focused taxi zones.

## Main Result 4: Top Noise Descriptors

The most common nighttime noise descriptor was Loud Music/Party across several boroughs. Other common descriptors included Banging/Pounding, Loud Talking, construction noise, car/truck music, and engine idling.

## Main Interpretation

The narrowed results show that taxi zones help focus the study on specific areas of late-night movement. Times Sq/Theatre District, Penn Station/Madison Sq West, Midtown Center, and Upper East Side zones had strong late-night taxi activity. At the same time, the noise complaint results show that nighttime noise is not only about taxi movement. Loud music, parties, residential noise, and construction also appear to be important sources of possible sleep disruption.

## Limitation

This project does not directly measure sleep. It uses nighttime 311 noise complaints as a proxy for possible sleep disruption. Also, the current local analysis uses borough-level 311 noise context rather than exact taxi-zone-level 311 spatial joins.