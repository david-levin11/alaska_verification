import os


USE_CLOUD_STORAGE = True # Set to true to append to S3 bucket database.  False saves site level .csv files locally
######################### Wx Elements ################################
ELEMENT = 'snow72hr'

######################### Directories #################################

HOME = os.path.abspath(os.path.dirname(__file__))

OBS = os.path.join(HOME, 'obs')

MODEL_DIR = os.path.join(HOME, 'model')

TMP = os.path.join(HOME, 'tmp_cache')

for directory in [OBS, MODEL_DIR, TMP]:
    os.makedirs(directory, exist_ok=True)
######################## File Names #################################

WIND_OBS_FILE = f"alaska_{ELEMENT.lower()}_obs.csv"

WIND_OBS_FILE_COMPRESSED = f"alaska_{ELEMENT.lower()}_obs.parquet"


###################### Synoptic Params ##########################
API_KEY = os.environ.get("SYNOPTIC_API_KEY", "")

TIMESERIES_URL = "https://api.synopticdata.com/v2/stations/timeseries"
# This will need to be changed after the new Synoptic statistics API is released.
STATISTICS_URL = "https://api.synopticdata.com/v2/stations/legacystats"

METADATA_URL = "https://api.synopticdata.com/v2/stations/metadata"

STATE = "ak"

HFMETAR = "0"

OBS_VARS = {"Wind": ["wind_direction", "wind_speed", "wind_gust"],
            "precip24hr": ["precip_intervals", "precip_accum"],
            "precip6hr": ["precip_intervals", "precip_accum"],
            "snow6hr": ["precip_intervals", "precip_accum"],
            "snow24hr": ["precip_intervals", "precip_accum"],
            "snow48hr": ["precip_intervals", "precip_accum"],
            "snow72hr": ["precip_intervals", "precip_accum"],
            "maxt": ["air_temp"],
            "mint": ['air_temp'],
            "temp2m": ['air_temp'],
            "rh": ['relative_humidity'],
            "minrh": ['relative_humidity']}
# Need to set this up for precip24hr and maxt mint
OBS_PARSE_VARS = {"Wind": ["wind_direction_set_1", "wind_speed_set_1", "wind_gust_set_1"],
                  "precip24hr": ["precip_24h"],
                  "precip6hr": ["precip_6h"],
                  "maxt": ["max_t"],
                  "mint": ["min_t"],
                  "temp2m": ["air_temp_set_1"],
                  "rh": ["relative_humidity_set_1"],
                  "minrh": ["relative_humidity_set_1"]}

OBS_RENAME_MAP = {
    "temp2m": {
        "air_temp_set_1": "temp2m"
    },
    "Wind": {
        "wind_speed_set_1": "obs_wind_speed_kts",
        "wind_direction_set_1": "obs_wind_dir_deg",
        "wind_gust_set_1": "obs_wind_gust_kts"
    },
    "rh": {
        "relative_humidity_set_1": "rh"
    }
}

NETWORK = "1,107,90,179,200,286,3004"

OBS_START = "202508010000"

OBS_END = "202508060000"
# Start with 1 second and back off
INITIAL_WAIT = 1
# Number of retry attempts
MAX_RETRIES = 5

################### Model Params ###################################
MODEL = 'nbm'

HERBIE_MODELS = ['hrrr','nbm','nbm_exp','nbmqmd','nbmqmd_exp','urma','rtma','gfs','rrfs']

HERBIE_PRODUCTS = {'nbm':'ak',
            'nbm_exp': 'ak',
            'nbmqmd': 'ak',
            'nbmqmd_exp': 'ak',
			'gfs':'pgrb2.0p25',
			'hrrr':'sfc',
			'rtma_ak':'ges',
			'urma_ak':'ges',
            'rrfs':'sfc',
			}

NBM_START_HOURS = {
    'nbm': [1,7,13,19],
    'nbm_exp': [1,7,13,19],
    'nbmqmd': [0,6,12,18],
    'nbmqmd_exp': [0,6,12,18]
}

HERBIE_FORECASTS = {
		'nbm':{
            # 01/07/13/19Z cycles: valid at 00/03/06/.../21Z through seven days.
            'Wind': list(range(2, 168, 3)),
            'snow24hr': [29,35,41,47,53,59,65,71,83,89,95,101,107,113,119,125,131,137,143,149,155,161],
            'snow48hr': [53,59,65,71,83,89,95,101,107,113,119,125,131,137,143,149,155,161],
            'snow72hr': [83,89,95,101,107,113,119,125,131,137,143,149,155,161],
            'snow6hr': [11,17,23,29,35,41,47,53,59,65,71,83,89,95,101,107,113,119,125,131,137,143,149,155,161],
            'maxt': [18, 30, 42, 54, 66, 78, 90, 102, 114, 126, 138, 150, 162, 174],
            'mint': [18, 30, 42, 54, 66, 78, 90, 102, 114, 126, 138, 150, 162, 174],
            'rh': list(range(3,168,3))
        },
        'nbm_exp': {
            'snow24hr': [29,35,41,47,53,59,65,71,83,89,95,101,107,113,119,125,131,137,143,149,155,161],
            'snow48hr': [53,59,65,71,83,89,95,101,107,113,119,125,131,137,143,149,155,161],
            'snow72hr': [83,89,95,101,107,113,119,125,131,137,143,149,155,161],
            'snow6hr': [11,17,23,29,35,41,47,53,59,65,71,83,89,95,101,107,113,119,125,131,137,143,149,155,161],
            'Wind':list(range(5,169,3)),
        },
        'nbmqmd': {
            'precip24hr': [24,30,36,48,60,72,84,96,108,120,132,144,156,168],
            'precip6hr': [6,12,18,24,30,36,42,48,54,60,66,72,78,84,90,96,102,108,114,120],
            'maxt': [18, 30, 42, 54, 66, 78, 90, 102, 114, 126, 138, 150, 162, 174],
            'mint': [18, 30, 42, 54, 66, 78, 90, 102, 114, 126, 138, 150, 162, 174],
            'rh': list(range(3, 169, 3)),
            'Wind': list(range(3, 169, 3)),
            'Gust': list(range(3, 169, 3))
        },
        'nbmqmd_exp': {
            'precip24hr': [24,30,36,48,60,72,84,96,108,120,132,144,156,168],
            'precip6hr': [6,12,18,24,30,36,42,48,54,60,66,72,78,84,90,96,102,108,114,120],
            'maxt': [18, 30, 42, 54, 66, 78, 90, 102, 114, 126, 138, 150, 162, 174],
            'mint': [18, 30, 42, 54, 66, 78, 90, 102, 114, 126, 138, 150, 162, 174],
            'rh': list(range(3,168,3)),
            'Wind': list(range(3,168,3)),
            'Gust': list(range(3,168,3))
        },
        # Keep f003 cumulative endpoints: f009 six-hour totals need f009 - f003.
		'hrrr':{
            'Wind': [3,6,9,12,15,18,21,24,27,30,33,36,39,42,45,48,51,54,57,60],
            'rh': [3,6,9,12,15,18,21,24,27,30,33,36,39,42,45,48,51,54,57,60],
            'precip6hr': [3,6,9,12,15,18,21,24,27,30,33,36,39,42,45,48,51,54,57,60],
            'snow6hr': [3,6,9,12,15,18,21,24,27,30,33,36,39,42,45,48,51,54,57,60],
        },
        'rrfs':{
            'Wind': list(range(3,85,3)),
            'rh': list(range(3,85,3)),
            'precip6hr': list(range(3,85,3)),
            'snow6hr': list(range(3,85,3))
        },
		'urma':{
            'Wind':[0]
          }  # same as rtma, no fcsts, just analysis
		}


AVAILABLE_FIELDS = {'nbm': ['Wind','snow6hr', 'snow24hr', 'snow48hr', 'snow72hr', 'mint', 'maxt', 'rh'],
                    'nbm_exp': ['snow6hr', 'snow24hr','snow48hr', 'snow72hr', 'Wind'],
                    'nbmqmd': ['precip24hr', 'precip6hr', "maxt", 'mint', 'Wind', 'Gust', 'rh'],
                    'nbmqmd_exp': ['precip24hr', 'precip6hr', "maxt", 'mint', 'Wind', 'Gust'],
                    'hrrr': ['Wind', 'precip6hr', 'snow6hr', 'rh'],
                    'rrfs': ['Wind', 'precip6hr', 'snow6hr', 'rh'],
                    'urma': ['Wind']}

PROBABILISTIC_ELEMENTS = {
    'nbm': ['snow6hr','snow24hr', 'snow48hr', 'snow72hr', 'maxt', 'mint', 'rh'],
    'nbmqmd': ['precip6hr','precip24hr', 'Wind', 'Gust', 'maxt', 'mint', 'rh'],
    'nbm_exp': ['snow6hr','snow24hr', 'snow48hr', 'snow72hr'],
    'nbmqmd_exp': ['precip6hr','precip24hr', 'Wind', 'Gust','maxt', 'mint'],
    'hrrr': [],
    'rrfs': [],
    'urma': []
}

HERBIE_CYCLES = {"nbm": "6h","nbm_exp": "6h", "nbmqmd": "6h", "nbmqmd_exp": "12h", "hrrr": "6h", "rrfs": "6h", "urma": "3h", "gfs": "6h", "rtma_ak": "3h"}

HERBIE_XARRAY_STRINGS = {'Wind': {'nbm': [':WIND:10 m above', ':WDIR:10 m above', ':GUST:10 m above'],
                                  'nbm_exp': [':WIND:10 m above', ':WDIR:10 m above', ':GUST:10 m above'],
                                  'nbmqmd_exp': [':WIND:10 m above'],
                                  'nbmqmd': [':WIND:10 m above'],
								   'hrrr': [':UGRD:10 m above',':VGRD:10 m above',':GUST:surface'],
                                   'rrfs': [':UGRD:10 m above',':VGRD:10 m above',':GUST:surface'],
                                   'urma': []},
                        'precip24hr': {'nbmqmd': [':APCP:surface:'],
                                       'nbmqmd_exp': [':APCP:surface:']},
                        'precip6hr': {'nbmqmd': [':APCP:surface:'],
                                      'nbmqmd_exp': [':APCP:surface:'],
                                      'hrrr': [':APCP:surface'],
                                      'rrfs': [':APCP:surface']},
                        'snow6hr': {'nbm': [':ASNOW:surface:'],
                                      'nbm_exp': [':ASNOW:surface:'],
                                      'hrrr': [':ASNOW:surface'],
                                      'rrfs': [':ASNOW:surface']},
                        'snow24hr': {'nbm': [':ASNOW:surface:'],
                                      'nbm_exp': [':ASNOW:surface:']},
                        'snow48hr': {'nbm': [':ASNOW:surface:'],
                                      'nbm_exp': [':ASNOW:surface:']},
                        'snow72hr': {'nbm': [':ASNOW:surface:'],
                                      'nbm_exp': [':ASNOW:surface:']},
                        'maxt': {'nbmqmd': [':TMP:2 m above ground:'],
                                 'nbmqmd_exp': [':TMP:2 m above ground:']},
                        'mint': {'nbmqmd': [':TMP:2 m above ground:'],
                                 'nbmqmd_exp': [':TMP:2 m above ground:']},
                        'rh': {'nbmqmd': [':RH:2 m above ground:'],
                                 'nbmqmd_exp': [':RH:2 m above ground:'],
                                 'hrrr': [':RH:2 m above ground:'],
                                 'rrfs': [':RH:2 m above ground:']},
                        'Gust': {'nbmqmd_exp': [':GUST:10 m above'],
                                 'nbmqmd': [':GUST:10 m above']}
                        }

QMD_CYCLES = {
    'precip24hr': {
    'nbmqmd': 24,
    'nbmqmd_exp': 24
    },
    'precip6hr': {
        'nbmqmd': 6,
        'nbmqmd_exp': 6
    },
    'snow6hr': {
        'nbm': 6,
        'nbm_exp': 6
    },
    'snow24hr': {
        'nbm': 24,
        'nbm_exp': 24
    },
    'snow48hr': {
        'nbm': 48,
        'nbm_exp': 48
    },
    'snow72hr': {
        'nbm': 72,
        'nbm_exp': 72
    },
    'maxt': {
        'nbmqmd': 18,
        'nbmqmd_exp': 18
    },
    'mint': {
        'nbmqmd': 18,
        'nbmqmd_exp': 18
    },
    'rh': {
        'nbmqmd': 6,
        'nbmqmd_exp': 6
    }
}

HERBIE_REQUIRED_PHRASES = {'Wind': {'nbm': ['10 m above ground'], 'hrrr': ['10 m above ground'],
                                    'nbm_exp': ['10 m above ground'],'rrfs': ['10 m above ground']},
                           'precip24hr': {'nbmqmd': ['APCP:surface']},
                           'precip6hr': {'nbmqmd': ['APCP:surface'], 'hrrr': ['APCP:surface'], 'rrfs': ['APCP:surface']},
                           'snow6hr': {'nbm': ['ASNOW:surface'], 'nbm_exp': ['ASNOW:surface'], 'hrrr': ['ASNOW:surface'], 'rrfs': ['ASNOW:surface']},
                           'snow24hr': {'nbm': ['ASNOW:surface'], 'nbm_exp': ['ASNOW:surface']},
                           'snow48hr': {'nbm': ['ASNOW:surface'], 'nbm_exp': ['ASNOW:surface']},
                           'snow72hr': {'nbm': ['ASNOW:surface'], 'nbm_exp': ['ASNOW:surface']},
                           'maxt': {'nbmqmd': [':TMP:2 m above ground:']},
                           'mint': {'nbmqmd': [':TMP:2 m above ground:']},
                           'rh': {'nbmqmd': [':RH:2 m above ground:'], 'hrrr': [':RH:2 m above ground:'],'rrfs': [':RH:2 m above ground:']}}

HERBIE_EXCLUDE_PHRASES = {'Wind': {'nbm': ['ens std dev'], 'nbm_exp': ['ens std dev'], 'hrrr': ['ens std dev'],'rrfs': ['ens std dev']},
                          'precip24hr': {'nbmqmd': ['ens std dev']},
                          'precip6hr': {'nbmqmd': ['ens std dev'], 'hrrr': ['ens std dev'],'rrfs': ['ens std dev']},
                          'snow6hr': {'nbm': ['prob'], 'nbm_exp': ['prob'], 'hrrr': ['ens std dev'],'rrfs': ['ens std dev']},
                          'snow24hr': {'nbm': ['prob'], 'nbm_exp': ['prob']},
                          'snow48hr': {'nbm': ['prob'], 'nbm_exp': ['prob']},
                          'snow72hr': {'nbm': ['prob'], 'nbm_exp': ['prob']},
                          'maxt': {'nbmqmd': ['ens std dev']},
                          'rh': {'nbmqmd': ['ens std dev'],'hrrr': ['ens std dev'], 'rrfs': ['ens std dev']},
                          'mint': {'nbmqmd': [':TMP:2 m above ground:']}}

HERBIE_RENAME_MAP = {
    "Wind": {
        "nbm": {
            "wdir10": "wind_dir_deg",
            "si10": "wind_speed_kt",
            "i10fg": "wind_gust_kt"
        },
        "nbm_exp": {
            "wdir10": "wind_dir_deg",
            "si10": "wind_speed_kt",
            "i10fg": "wind_gust_kt"
        },
        "nbmqmd_exp": {
            "si10": "wind_speed_kt",
            "i10fg": "wind_gust_kt"
        },
        "nbmqmd": {
            "si10": "wind_speed_kt",
            "i10fg": "wind_gust_kt"
        },
        "urma": {
            "wdir10": "wind_dir_deg",
            "si10": "wind_speed_kt",
            "i10fg": "wind_gust_kt"
        },
        "hrrr": {
            "u10": "u_wind",
            "v10": "v_wind",
            "gust": "wind_gust_kt"
        },
        "rrfs": {
            "u10": "u_wind",
            "v10": "v_wind",
            "gust": "wind_gust_kt"
        }
    },
    "Gust": {
        "nbmqmd_exp": {
            "i10fg": "wind_gust_kt"
        },
        "nbmqmd": {
            "i10fg": "wind_gust_kt"
        }
    },
    "precip24hr": {
        "nbmqmd": {
            "apcp": "precip_accum_24hr"
        },
        "nbmqmd_exp": {
            "apcp": "precip_accum_24hr"
        }
    },
    "precip6hr": {
        "nbmqmd": {
            "apcp": "precip_accum_6hr"
        },
        "nbmqmd_exp": {
            "apcp": "precip_accum_6hr"
        },
        "hrrr": {
            "tp": "precip_accum"
        },
        "rrfs": {
            "tp": "precip_accum"
        }
    },
    "snow6hr": {
        "nbm": {
            "unknown": "snow_accum_6hr"
        },
        "nbm_exp": {
            "unknown": "snow_accum_6hr"
        },
        "hrrr": {
            "unknown": "snow_accum"
        },
        "rrfs": {
            "unknown": "snow_accum"
        }
    },
    "snow24hr": {
        "nbm": {
            "unknown": "snow_accum_24hr"
        },
        "nbm_exp": {
            "unknown": "snow_accum_24hr"
        }
    },
    "snow48hr": {
        "nbm": {
            "unknown": "snow_accum_48hr"
        },
        "nbm_exp": {
            "unknown": "snow_accum_48hr"
        }
    },
    "snow72hr": {
        "nbm": {
            "unknown": "snow_accum_72hr"
        },
        "nbm_exp": {
            "unknown": "snow_accum_72hr"
        }
    },
    "maxt": {
        "nbmqmd": {
            "t2m": "max_temp"
        },
        "nbmqmd_exp": {
            "t2m": "max_temp"
        }
    },
    "mint": {
        "nbmqmd": {
            "t2m": "min_temp"
        },
        "nbmqmd_exp": {
            "t2m": "min_temp"
        }
    
    },
    "rh": {
        "nbmqmd": {
            "rh": "rh"
        },
        "nbmqmd_exp": {
            "rh": "rh"
        },
        "hrrr": {
            "r2": "rh"
        },
        "rrfs": {
            "r2": "rh"
        }
    }
}

HERBIE_UNIT_CONVERSIONS = {
    "Wind": {
        "nbm": {
            "wind_speed_kt": 1.94384,
            "wind_gust_kt": 1.94384
        },
        "nbm_exp": {
            "wind_speed_kt": 1.94384,
            "wind_gust_kt": 1.94384
        },
        "nbmqmd_exp": {
            "wind_speed_kt": 1.94384,
            "wind_gust_kt": 1.94384
        },
        "nbmqmd": {
            "wind_speed_kt": 1.94384,
            "wind_gust_kt": 1.94384
        },
        "urma": {
            "wind_speed_kt": 1.94384,
            "wind_gust_kt": 1.94384
        },
        "hrrr": {
            "u_wind": 1.94384,
            "v_wind": 1.94384,
            "wind_gust_kt": 1.9484
        },
        "rrfs": {
            "u_wind": 1.94384,
            "v_wind": 1.94384,
            "wind_gust_kt": 1.9484
        }
    },
    "Gust": {
        "nbmqmd_exp": {
            "wind_gust_kt": 1.9484
        },
        "nbmqmd": {
            "wind_gust_kt": 1.9484
        }
    },
    "precip24hr": {
        "nbmqmd":  {"precip24hr": 0.0393701
        },
        "nbmqmd_exp":  {"precip24hr": 0.0393701
        }
    },
    "precip6hr": {
        "nbmqmd":  {"precip6hr": 0.0393701
        },
        "nbmqmd_exp":  {"precip6hr": 0.0393701
        },
        "hrrr":  {"precip6hr": 0.0393701
        },
        "rrfs":  {"precip6hr": 0.0393701
        }
    },
    "snow6hr": {
        "nbm":  {"snow6hr": 39.3701
        },
        "nbm_exp":  {"snow6hr": 39.3701
        },
        "hrrr":  {"snow6hr": 39.3701
        },
        "rrfs":  {"snow6hr": 39.3701
        }
    },
    "snow24hr": {
        "nbm":  {"snow24hr": 39.3701
        },
        "nbm_exp":  {"snow24hr": 39.3701
        } 
    },
    "snow48hr": {
        "nbm":  {"snow48hr": 39.3701
        },
        "nbm_exp":  {"snow48hr": 39.3701
        } 
    },
    "snow72hr": {
        "nbm":  {"snow72hr": 39.3701
        },
        "nbm_exp":  {"snow72hr": 39.3701
        } 
    },
    "maxt": {
        "nbmqmd":  {"maxt": 1.8
        },
        "nbmqmd_exp":  {"maxt": 1.8
        }
    },
    "mint": {
        "nbmqmd":  {"mint": 1.8
        },
        "nbmqmd_exp":  {"mint": 1.8
        }
    },
    "rh": {
        "nbmqmd":  {"rh": 1
        },
        "nbmqmd_exp":  {"rh": 1
        },
        "hrrr": {
            "rh": 1
        },
        "rrfs": {
            "rh": 1
        }
    }
}


HERBIE_DOMAIN = "ak"


########################## NDFD Params #################################
NDFD_DIR = 'ndfd'

NDFD_DICT = {"Wind": 
                {"wspd": ["YCRZ98", "YCRZ97"], 
                "wdir": ["YBRZ98", "YBRZ97"]
                },
            "Gust": 
                {"wgust": ["YWRZ98"]
                 },
            "precip6hr": 
                {"qpf": ["YIRZ98"]
                 },
            "maxt": 
                {"maxt": ["YGRZ98", "YGRZ97"]
                 },
            "mint": 
                {"mint": ["YHRZ98", "YHRZ97"]
                 },
            "snow6hr": 
                {"snow": ["YSRZ98"]
                 },
            "rh": 
                {"rh": ["YRRZ98", "YRRZ97"]
                 },
            "minrh":
                {"minrh": ["ZRRZ98", "ZRRZ97"]
                 }
            }

# NDFD_SPEED_STRING = "YCRZ98"

# NDFD_DIR_STRING = "YBRZ98"

# NDFD_GUST_STRING = "YWRZ98"

# NDFD_SPEED_STRING_EXT = "YCRZ97"

# NDFD_DIR_STRING_EXT = "YBRZ97"

NDFD_FILE_STRINGS = {"Wind":["wspd", "wdir"],
                    "Gust": ["wgust"],
                    "precip6hr": ["qpf"],
                    "maxt": ["maxt"],
                    "mint": ["mint"],
                    "snow6hr": ["snow"],
                    "rh": ["rh"],
                    "minrh": ["minrh"]
                    }

NDFD_ELEMENT_STRINGS = {"Wind": ["si10", "wdir10"],
                        "Gust": ["i10fg"],
                        "precip6hr": ["unknown"],
                        "maxt": ["tmax"],
                        "mint": ["tmin"],
                        "snow6hr": ["unknown"],
                        "rh": ["r2"],
                        # Some ecCodes tables call parameter 0/1/198 unknown.
                        # The extractor validates the actual GRIB messages.
                        "minrh": ["unknown"]
                    }

##################### AWS Params #################################

NDFD_S3_URL = "s3://alaska-verification/ndfd/"

NDFD_S3_BASE = "s3://noaa-ndfd-pds/wmo"

NBM_S3_URL = "https://noaa-nbm-grib2-pds.s3.amazonaws.com/"

S3_URLS = {"ndfd": "s3://alaska-verification/ndfd/",
            "nbm": "s3://alaska-verification/nbm/",
            "nbm_exp": "s3://alaska-verification/nbm_exp/",
              "obs": "s3://alaska-verification/obs/",
                'hrrr': "s3://alaska-verification/hrrr/",
                'urma': "s3://alaska-verification/urma/",
                "nbmqmd": "s3://alaska-verification/nbmqmd/",
                "nbmqmd_exp": "s3://alaska-verification/nbmqmd_exp/",
                'rrfs': "s3://alaska-verification/rrfs/",
              }

MODEL_URLS = {'nbm': "https://noaa-nbm-grib2-pds.s3.amazonaws.com",
              'nbm_exp': "https://noaa-nbm-para-pds.s3.amazonaws.com",
              'nbmqmd': "https://noaa-nbm-grib2-pds.s3.amazonaws.com",
              'nbmqmd_exp': "https://noaa-nbm-para-pds.s3.amazonaws.com",
               'hrrr':'https://noaa-hrrr-bdp-pds.s3.amazonaws.com',
                 'urma': 'https://noaa-urma-pds.s3.amazonaws.com',
                 'rrfs': 'https://noaa-rrfs-ops-pds.s3.amazonaws.com'
                 }


#################### Processing Params ########################
# for process pool operations
MAX_WORKERS = 4

# Instantaneous 2-meter temperature, distinct from daily maxt/mint.
for _model in ('hrrr', 'rrfs'):
    AVAILABLE_FIELDS[_model].append('temp2m')
    HERBIE_FORECASTS[_model]['temp2m'] = list(HERBIE_FORECASTS[_model]['rh'])
HERBIE_XARRAY_STRINGS['temp2m'] = {
    model: [':TMP:2 m above ground:'] for model in ('hrrr', 'rrfs')
}
HERBIE_REQUIRED_PHRASES['temp2m'] = {
    model: [':TMP:2 m above ground:'] for model in ('hrrr', 'rrfs')
}
HERBIE_EXCLUDE_PHRASES['temp2m'] = {
    model: ['ens std dev'] for model in ('hrrr', 'rrfs')
}
HERBIE_RENAME_MAP['temp2m'] = {
    model: {'t2m': 'temp_2m_f'} for model in ('hrrr', 'rrfs')
}
# Temperature needs an offset, applied explicitly during extraction.
HERBIE_UNIT_CONVERSIONS['temp2m'] = {'hrrr': {}, 'rrfs': {}}

# URMA analyses contain hourly near-surface fields, not forecasts.
HERBIE_CYCLES['urma'] = '1h'
HERBIE_XARRAY_STRINGS['Wind']['urma'] = [
    ':WIND:10 m above ground:', ':WDIR:10 m above ground:', ':GUST:10 m above ground:']
for _element, _search, _rename in (
    ('Gust', [':GUST:10 m above ground:'], {'gust': 'wind_gust_kt'}),
    ('temp2m', [':TMP:2 m above ground:'], {'t2m': 'temp_2m_f'}),
    ('dewpoint2m', [':DPT:2 m above ground:'], {'d2m': 'dewpoint_2m_f'}),
    ('rh', [':TMP:2 m above ground:', ':DPT:2 m above ground:'], {'r2': 'rh'}),
):
    AVAILABLE_FIELDS['urma'].append(_element)
    HERBIE_FORECASTS['urma'][_element] = [0]
    HERBIE_XARRAY_STRINGS.setdefault(_element, {})['urma'] = _search
    HERBIE_RENAME_MAP.setdefault(_element, {})['urma'] = _rename
    HERBIE_UNIT_CONVERSIONS.setdefault(_element, {})['urma'] = {}

# Source runs are archived once; six-hour lagging happens in ensemble_processing.
RRFS_MEMBERS = ("m001", "m002", "m003", "m004", "m005")
MODEL_URLS["rrfs"] = "https://noaa-rrfs-ops-pds.s3.amazonaws.com"
MODEL_URLS["rrfsens"] = MODEL_URLS["rrfs"]
HERBIE_MODELS.append("rrfsens")
AVAILABLE_FIELDS["rrfsens"] = list(AVAILABLE_FIELDS["rrfs"])
HERBIE_FORECASTS["rrfsens"] = {field: list(range(3, 61, 3))
                               for field in AVAILABLE_FIELDS["rrfsens"]}
HERBIE_CYCLES["rrfsens"] = "6h"
S3_URLS["rrfsens"] = "s3://alaska-verification/rrfsens/"

# These deterministic fields come from QMD, but retain NBM archive identity.
from nbm_deterministic import ELEMENTS as NBM_DETERMINISTIC_QMD_ELEMENTS
# QMD source lookup only: MinRH is not exposed as a percentile NBMQMD element.
# Candidate leads across all four initializations. URL generation selects
# the daily valid hour for each extremum before requesting indexes.
QMD_END_HOURS = {'maxt': 6, 'mint': 18, 'minrh': 6}
for _field in ('maxt', 'mint'):
    HERBIE_FORECASTS['nbmqmd'][_field] = list(range(18, 175, 6))
HERBIE_FORECASTS['nbmqmd']['minrh'] = list(range(12, 175, 6))
HERBIE_XARRAY_STRINGS['minrh'] = {'nbmqmd': [':MINRH:2 m above ground:']}
HERBIE_REQUIRED_PHRASES['minrh'] = {'nbmqmd': [':MINRH:2 m above ground:']}
HERBIE_EXCLUDE_PHRASES['minrh'] = {}
HERBIE_RENAME_MAP['minrh'] = {}
HERBIE_UNIT_CONVERSIONS['minrh'] = {}
for _element in NBM_DETERMINISTIC_QMD_ELEMENTS:
    if _element not in AVAILABLE_FIELDS['nbm']:
        AVAILABLE_FIELDS['nbm'].append(_element)
    HERBIE_FORECASTS['nbm'][_element] = list(HERBIE_FORECASTS['nbmqmd'][_element])
    if _element in PROBABILISTIC_ELEMENTS['nbm']:
        PROBABILISTIC_ELEMENTS['nbm'].remove(_element)
    HERBIE_XARRAY_STRINGS[_element]['nbm'] = list(HERBIE_XARRAY_STRINGS[_element]['nbmqmd'])
    HERBIE_REQUIRED_PHRASES[_element]['nbm'] = list(HERBIE_XARRAY_STRINGS[_element]['nbmqmd'])
    HERBIE_EXCLUDE_PHRASES[_element]['nbm'] = ['% level', 'prob', 'ens mean', 'ens std dev']
    _source_var = 'minrh' if _element == 'minrh' else ('tp' if _element.startswith('precip') else 't2m')
    HERBIE_RENAME_MAP[_element]['nbm'] = {_source_var: _element}
    HERBIE_UNIT_CONVERSIONS[_element]['nbm'] = {}

# Region selection is explicit at entry points; importing config defaults to Alaska.
from copy import deepcopy
from region_config import normalize_region

_REGION_KEYS = ('AVAILABLE_FIELDS', 'HERBIE_FORECASTS', 'HERBIE_PRODUCTS',
                'HERBIE_MODELS', 'NDFD_DICT', 'NDFD_FILE_STRINGS', 'OBS_VARS',
                'S3_URLS')
_ALASKA_CONFIG = {key: deepcopy(globals()[key]) for key in _REGION_KEYS}


def configure_region(region='alaska'):
    """Select paths and supported products without accumulating mutations."""
    global REGION, STATE, HERBIE_DOMAIN, OBS, MODEL_DIR, TMP, NDFD_DIR
    global WIND_OBS_FILE, WIND_OBS_FILE_COMPRESSED, NDFD_S3_URL
    REGION = normalize_region(region)
    for key, value in _ALASKA_CONFIG.items():
        globals()[key] = deepcopy(value)
    STATE = HERBIE_DOMAIN = 'hi' if REGION == 'hawaii' else 'ak'
    root = os.path.join(HOME, 'hawaii') if REGION == 'hawaii' else HOME
    OBS = os.path.join(root, 'obs')
    MODEL_DIR = os.path.join(root, 'model')
    TMP = os.path.join(root, 'tmp_cache')
    NDFD_DIR = os.path.join(root, 'ndfd') if REGION == 'hawaii' else 'ndfd'
    WIND_OBS_FILE = f'{REGION}_{ELEMENT.lower()}_obs.csv'
    WIND_OBS_FILE_COMPRESSED = f'{REGION}_{ELEMENT.lower()}_obs.parquet'
    if REGION == 'hawaii':
        # HRRR has no Hawaii product. Snow is intentionally excluded.
        AVAILABLE_FIELDS.pop('hrrr', None)
        for model in AVAILABLE_FIELDS:
            AVAILABLE_FIELDS[model] = [f for f in AVAILABLE_FIELDS[model] if not f.startswith('snow')]
        AVAILABLE_FIELDS['nbm'] = ['Wind', *NBM_DETERMINISTIC_QMD_ELEMENTS]
        globals()['HERBIE_MODELS'] = list(AVAILABLE_FIELDS)
        for model in ('nbm', 'nbm_exp', 'nbmqmd', 'nbmqmd_exp'):
            HERBIE_PRODUCTS[model] = 'hi'
        for key in ('NDFD_DICT', 'NDFD_FILE_STRINGS', 'OBS_VARS'):
            globals()[key] = {k: v for k, v in globals()[key].items() if not k.startswith('snow')}
        for components in NDFD_DICT.values():
            for component, prefixes in components.items():
                components[component] = [p[:2] + 'S' + p[3:] for p in prefixes]
        for model, url in S3_URLS.items():
            S3_URLS[model] = url.replace('s3://alaska-verification/', 's3://alaska-verification/hawaii/', 1)
    NDFD_S3_URL = S3_URLS['ndfd']
    for directory in (OBS, MODEL_DIR, TMP):
        os.makedirs(directory, exist_ok=True)
    return REGION


configure_region()
