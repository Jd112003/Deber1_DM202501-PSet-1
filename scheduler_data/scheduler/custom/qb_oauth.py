from mage_ai.data_preparation.shared.secrets import get_secret_value
import requests

@custom
def refresh_qb_access_token():
    client_id = get_secret_value('qb_client_id')
    client_secret = get_secret_value('qb_client_secret')
    refresh_token = get_secret_value('qb_refresh_token')
    
    url = "https://oauth.platform.intuit.com/oauth2/v1/tokens/bearer"
    
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/x-www-form-urlencoded"
    }
    
    data = {
        "grant_type": "refresh_token",
        "refresh_token": refresh_token
    }
    
    auth = (client_id, client_secret)
    
    response = requests.post(url, headers=headers, data=data, auth=auth)
    response.raise_for_status()
    tokens = response.json()
    
    return tokens