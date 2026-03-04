import sys
import os
import pytest
from unittest.mock import patch, MagicMock
from airflow.models import DagBag

# Ajoute le dossier 'dags' au chemin de recherche de Python
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../dags')))
from producer import get_data, format_data
from producer import stream_data

## --- TESTS UNITAIRES ---

def test_format_data_success():
    """Vérifie que le formattage extrait les bons champs"""
    mock_article = {
        'source': {'name': 'Tesla Blog'},
        'author': 'Elon Musk',
        'title': 'New Model S',
        'description': 'Description here',
        'publishedAt': '2026-02-28',
        'url': 'https://tesla.com'
    }
    
    result = format_data(mock_article)
    
    assert result['name'] == 'Tesla Blog'
    assert result['author'] == 'Elon Musk'
    assert result['title'] == 'New Model S'

def test_get_data_empty_api():
    """Vérifie le comportement si l'API ne renvoie aucun article"""
    with patch('requests.get') as mock_get:
        # On simule une réponse JSON vide
        mock_get.return_value.json.return_value = {'articles': []}
        mock_get.return_value.status_code = 200
        
        result = get_data("http://fakeurl.com")
        assert result is None

@patch('time.sleep')            
@patch('time.time')             
@patch('Kafka.KafkaProducer') 
@patch('producer.get_data')     
def test_stream_data_loop_success(mock_sleep, mock_time, mock_kafka, mock_get_data):
    """
    Test qui force la boucle à s'exécuter une fois et vérifie l'envoi Kafka
    """
    # 1. Configuration des mocks
    mock_time.side_effect = [1000, 1010, 1100] # Simule le passage du temps
    mock_sleep.return_value = None             # Empêche le test de réellement attendre
    
    # Simule un article retourné par l'API
    mock_get_data.return_value = [{
        'source': {'name': 'Reuters'},
        'author': 'Jean Dupont',
        'title': 'Test Article',
        'description': 'Description',
        'publishedAt': '2026-02-28',
        'url': 'https://test.com'
    }]

    # Simulation de l'instance Kafka
    mock_producer_instance = MagicMock()
    mock_kafka.return_value = mock_producer_instance

    # 2. Appel de la fonction (elle doit s'arrêter après un cycle grâce au side_effect de time)
    # Note : Assurez-vous que votre fonction 'stream_data' dans producer.py 
    # utilise bien 'time.time()' et 'time.sleep()'
    try:
        stream_data()
    except StopIteration:
        pass # Si votre boucle est infinie, on l'arrête via une exception ou le side_effect

    # 3. Vérifications

    # Est-ce que KafkaProducer a été initialisé ?
    assert mock_kafka.called
    
    # Est-ce que la méthode .send() a été appelée ?
    assert mock_producer_instance.send.called
    
    # Vérifier le contenu envoyé (optionnel mais recommandé)
    args, kwargs = mock_producer_instance.send.call_args
    assert args[0] == 'news_api' # Le topic
    assert args[1]['name'] == 'Reuters' # La donnée formatée

def test_dag_integrity():
    # Changez '.' par '/opt/airflow/dags'
    dagbag = DagBag(dag_folder='/opt/airflow/dags', include_examples=False)
    dag = dagbag.get_dag('news_automation')
    
    assert dagbag.import_errors == {}
    assert dag is not None
    assert len(dag.tasks) == 1
    assert dag.tasks[0].task_id == 'stream_data_from_api'