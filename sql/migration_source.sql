ALTER TABLE hashtag_counts ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'inconnu';
ALTER TABLE hashtag_counts DROP CONSTRAINT IF EXISTS hashtag_counts_pkey;
ALTER TABLE hashtag_counts ADD PRIMARY KEY (window_start, source, hashtag);
ALTER TABLE trends ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'inconnu';
ALTER TABLE trends DROP CONSTRAINT IF EXISTS trends_pkey;
ALTER TABLE trends ADD PRIMARY KEY (window_start, source, hashtag);
