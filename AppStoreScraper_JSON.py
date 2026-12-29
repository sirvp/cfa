# APPSTORE REVIEWS SCRAPER (JSON output)
# Fetches the last `period` days of iOS App Store reviews and merges them into the
# newest existing file. Fetching logic is shared with the other variant in review_sources.py.

import review_sources as rs

# Set the desired parameters
country = "gb"  # Country code for the App Store
app_id = "562202559"
period = 180  # Number of days you need reviews for till today

if __name__ == "__main__":
    since = rs.window_start(period)
    new = rs.fetch_appstore(country, app_id, since)
    reviews = rs.merge_reviews(rs.load_latest("AppStore", "json"), new, since)
    rs.save_reviews(reviews, "AppStore", since, period, "json", rs.APPSTORE_FIELDS)
