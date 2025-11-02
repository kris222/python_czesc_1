import csv
import time
import requests

     
# Sciaga dane z pliku z linku 
def downloadFileWithExceptionsCovered(url: str, fileName: str = "latest.csv") -> None:
    try: 
        response = requests.get(url)
        initiate_exceptions(response)
        with open(fileName, "wb") as file:
            file.write(response.content)    
    except AccessDeniedError as e:
        print(f"Błąd 403: {e.infoGeneral} {e.infoDetailed}")
    except NotFoundError as e:
        print(f"Błąd 404: {e.infoGeneral} {e.infoDetailed}") 
    else:
        print(f"Nie wystapily bledy pobierania")
   
# Sprawdza status odpowiedzi serwera i inicjuje wyjatki
def initiate_exceptions(response: requests.Response) -> None:
    if response.status_code == 404:
        raise NotFoundError()
    elif response.status_code == 403:
        raise AccessDeniedError()

# Bazowa klas bledu sciagania
class DownloadError(Exception):
    """Bazowy wyjątek dla błędów podczas pobierania pliku."""
    infoGeneral="Blad pobierania."
    pass

# Klasa bledu DownloadError
class NotFoundError(DownloadError):
    infoDetailed="Link do nie istniejacego zasobu."
    pass

# Klasa bledu AccessDenied
class AccessDeniedError(DownloadError):
    """Wyjątek dla błędu 403 – brak dostępu do zasobu."""
    infoDetailed="Zabroniony dostep do zasobu"
    pass

# Dekorator logujacy czas wykonywania funkcji 
def time_logger(func):
    def wrapper(*args, **kwargs):
        print(f"Start funkcji '{func.__name__}' o {time.strftime('%H:%M:%S')}")
        start = time.time()
        wynik = func(*args, **kwargs)
        end = time.time()
        print(f"Koniec funkcji '{func.__name__}' o {time.strftime('%H:%M:%S')}")
        print(f"Czas wykonania: {end - start:.4f} sekundy\n")
        return wynik
    return wrapper

# klasa ETL operujaca na pliku CSV
class ETL_Processor:
    def __init__(self, input_file_path):
        self.input_file_path = input_file_path

    def extract(self):
        with open(self.input_file_path, 'r') as file:
            for line in file:
                yield line.strip()

    def transform(self, lines):
        for  id,line in enumerate(lines, start=1):
            values = line.split(',')
            valid_num = self.values_as_numbers(values)
            yield id, sum(valid_num), self.average_of_list(valid_num), self.missing_indices(valid_num) 

    def load(self, transformed_data, values_output='values.csv', missing_output='missing_values.csv'):
        with open(values_output, 'w', newline='') as values_file, \
             open(missing_output, 'w', newline='') as missing_file:
            values_writer = csv.writer(values_file)
            missing_writer = csv.writer(missing_file)
            values_writer.writerow(['row_number', 'sum', 'average'])
            missing_writer.writerow(['row_number', 'missing_columns'])
            for idx, total_sum, average, missing_indices in transformed_data:
                values_writer.writerow([idx, total_sum, average])
                if len(missing_indices) > 0: 
                    missing_str = f"[{','.join(map(str, missing_indices))}]"
                    missing_writer.writerow([idx, missing_str])
    # konwertuje liste liczb lub myslnikow na liste tylko liczb  (bez myslnikow)
    def values_as_numbers(self,lista):     
        return [float(v) for v in lista if v != '-']
    
    # znajduje liste indeksow gdzie wystepuja myslniki
    def missing_indices(self,list):
        return [i for i, v in enumerate(list) if v == '-']
    
    # oblicza sume z listy liczb
    def suma_listy(self,lista):    
        return sum(float(x) for x in lista if x != '-')

    # oblicza srednia z listy liczb
    def average_of_list(self,lista):  
        liczby= self.values_as_numbers(lista) 
        return self.suma_listy(liczby) / len(liczby) if len(liczby)>0 else 0 
    
    #Przetwarza plik wsadowy z  dodanym  dekoratorem logowania czasu 
    @time_logger
    def run(self):
        """Runs the ETL process as load(transform(extract()))."""
        self.load(self.transform(self.extract()))


##---------------------------------------------------------------------------------------------
## Przypadki uzycia
##---------------------------------------------------------------------------------------------

if __name__ == "__main__":

    url_OK = "https://oleksandr-fedoruk.com/wp-content/uploads/2025/10/sample.csv"
    url_403 = "https://httpbingo.org/status/403" 
    url_404 = "https://oleksandr-fedoruk.com/wp-content/uploads/2025/10/nieIstniejacy.csv"
   
    # Z domyślną nazwą OK
    downloadFileWithExceptionsCovered(url_OK)

   # Z własną nazwą OK
    downloadFileWithExceptionsCovered(url_OK, "example.txt")

    # Z domyślną nazwą Blad 403
    downloadFileWithExceptionsCovered(url_403,"example.txt")
    
    # Z własną nazwą Blad 404
    downloadFileWithExceptionsCovered(url_404, "example.txt")

    # Wykonanie procesu ETL
    etl = ETL_Processor('latest.csv')
    etl.run()