Script d'evaluation du sentiment (M3, jour 1)

Prerequis : le fichier sentiment140_10000.csv (fourni par M1) doit etre
place dans le meme dossier que evaluation_fichier.py.

Installation et lancement :
python -m pip install -r requirements.txt
python -c "import nltk; nltk.download('vader_lexicon')"
python -m textblob.download_corpora
python evaluation_fichier.py

Resultat attendu :
VADER      71.5%   28.3%
TextBlob   68.3%   38.3%