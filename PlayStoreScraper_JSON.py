# PLAYSTORE REVIEWS SCRAPER (JSON output)
# Fetches every Google Play Store review from the last `period` days.
# Fetching logic is shared with the other variant in review_sources.py.

import review_sources as rs

# Set the desired parameters
app_id = "uk.co.scottishpower"
lang = "en"
country = "uk"
period = 180  # Number of days before current date you need reviews for

if __name__ == "__main__":
    since = rs.window_start(period)
    reviews = rs.fetch_playstore(app_id, lang, country, since)
    rs.save_reviews(reviews, "Playstore", since, period, "json", rs.PLAYSTORE_FIELDS)
