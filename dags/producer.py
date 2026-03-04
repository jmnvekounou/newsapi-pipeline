from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
import json
import logging
import time
import requests
from kafka import KafkaProducer

default_args = {
    'owner': 'Moise',
    'start_date': datetime(2026, 2, 9, 15, 40)
}


def get_data(url):
    """
    Fonction qui recupere a partir d'un API les donnees sur
    les articles relatifs aux nouvelles

    Elle recoit un url et envoie une requete vers l'url et
    retourne le resultat

    Args:
    url (chaine de caractere) : l'url

    Returns:
        dict: Les donnees de l'article si reussi
        None: si echec
    """
    
    aucun_article = None

    try:
        res = requests.get(url, timeout=10)
        res.raise_for_status()
        data = res.json()

        # NewsAPI retourne une liste sous la clé 'articles'
        articles = data.get('articles', [])
        if not articles:
            logging.warning("API returned empty results")
            return aucun_article

        return articles

    except Exception as e:
        logging.error(f"Error fetching data from API: {e}")
        return aucun_article

def format_data(article):
    if not article:
        return aucun_article

    # Structure réelle de NewsAPI
    data = {
        'name': article.get('source', {}).get('name'),
        'author': article.get('author'),
        'title': article.get('title'),
        'description': article.get('description'),
        'publishedAt': article.get('publishedAt'),
        'address_url': article.get('url')
    }
    return data

def stream_data():
    
    producer = KafkaProducer(
        bootstrap_servers=['broker:29092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        max_block_ms=5000
    )
    
    url = "https://newsapi.org/v2/everything?q=tesla&from=2026-01-21&sortBy=publishedAt&apiKey=4b4d2df5950349d893d9a29a21bc4ff6"
    cur_time = time.time()

    # Boucle pendant 1 minute
    while time.time() < cur_time + 60:
        try:
            results = get_data(url)
            for result in results:
                if result:
                    # Formattage du resultat
                    formatted = format_data(result)
                    if formatted:
                        producer.send('news_api', formatted)
                        producer.flush()
                    # Mettons une pause ici
                    time.sleep(10)
        except Exception as e:
            logging.error(f"Une erreur s'est produite : {e}")
            continue

# Définition du DAG qui declenche l'execution de stream_data
with DAG(
    'news_automation',
    default_args=default_args,
    schedule='@daily',
    catchup=False
) as dag:

    streaming_task = PythonOperator(
        task_id='stream_data_from_api',
        python_callable=stream_data
    )
