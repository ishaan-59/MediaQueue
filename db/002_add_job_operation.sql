ALTER TABLE jobs
ADD COLUMN operation TEXT NOT NULL DEFAULT 'thumbnail' 
CHECK (operation IN ('thumbnail', 'compress', 'transcribe'));