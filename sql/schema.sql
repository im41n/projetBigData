CREATE TABLE IF NOT EXISTS hashtag_counts (
  window_start TIMESTAMP,
  hashtag TEXT,
  count INT,
  PRIMARY KEY (window_start, hashtag)
);

CREATE TABLE IF NOT EXISTS trends (
  window_start TIMESTAMP,
  hashtag TEXT,
  count INT,
  is_trending BOOLEAN,
  PRIMARY KEY (window_start, hashtag)
);

CREATE TABLE IF NOT EXISTS sentiment_by_window (
  window_start TIMESTAMP,
  positifs INT,
  negatifs INT,
  neutres INT,
  PRIMARY KEY (window_start)
);