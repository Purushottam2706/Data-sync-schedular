from datetime import datetime, timedelta
import logging

logger = logging.getLogger(__name__)

# Without procedure 
def _transferSmallcaseData(sql_conn, oracle_conn):
    today = datetime.now().date()
    yesterday = today - timedelta(days=1)
    
    query = """
    SELECT * FROM Tbl_MF_SMALLCASE_DATA
    WHERE CAST(CreatedAT AS DATE) IN (CAST(GETDATE() AS DATE), CAST(DATEADD(DAY, -1, GETDATE()) AS DATE)) AND unit <>  '0'
    """
    
    logger.info("Fetching SMALLCASE data from SQL Server")
    smallcaseData = sql_conn.executeQuery(query)
    logger.info(f"Fetched {len(smallcaseData)} records from Tbl_MF_SMALLCASE_DATA")
    if smallcaseData:
        # Prepare delete binds
        delete_binds = [{'pan': row['pan']} for row in smallcaseData if 'pan' in row]
        
        # Delete existing records
        delete_query = "DELETE FROM wealthmaker.Tbl_MF_SMALLCASE_DATA WHERE pan = :pan"
        executeMany(oracle_conn, delete_query, delete_binds)
        logger.info(f"Deleted {len(delete_binds)} matching records from Tbl_MF_SMALLCASE_DATA")
        
        # Prepare insert binds
        insert_binds = [{
            'pan': row["pan"],
            'amc': row["AMC"],
            'amc_code': row["AMC_Code"],
            'isin': row["isin"],
            'scheme_name': row["Scheme_Name"],
            'scheme_code': row["Scheme_Code"],
            'unit': row["unit"],
            'folio_number': row["folioNumber"],
            'broker_code': row["BrokerCode"],
            'is_demate': row["isDemate"],
            'rta_code': row["RtaCode"],
            'assets_type': row["Assets_Type"],
            'fund_type': row["Fund_Type"],
            'kyc_status': row["KYC_Status"],
            'last_trxn_date': datetime.strptime(row["lastTrxnDate"],'%d-%b-%Y').strftime("%d-%b-%Y")  if row.get("lastTrxnDate") else " ",
            'last_nav_date': datetime.strptime(row["lastNavDate"],'%d-%b-%Y').strftime("%d-%b-%Y")  if row.get("lastTrxnDate") else " ",
            'nav': row["NAV"],
            'invested_value': row["investedValue"],
            'current_value': row["currentValue"],
            'total_return': row["totalReturn"],
            'current_returns_percentage': row["currentReturnsPercentage"],
            'average_price': row["averagePrice"],
            'created_at': row["CreatedAT"],
            'overall_xirr': row["OverAll_Xirr"],
            'folio_xirr': row["FOLIO_XIRR"],
        } for row in smallcaseData]
        
        # Insert new records
        insert_query = """
        INSERT INTO wealthmaker.Tbl_MF_SMALLCASE_DATA (
            PAN, AMC, AMC_CODE, ISIN, SCHEME_NAME,
            SCHEME_CODE, UNIT, FOLIONUMBER, BROKERCODE, ISDEMATE,
            RTACODE, ASSETS_TYPE, FUND_TYPE, KYC_STATUS, LASTTRXNDATE,
            LASTNAVDATE, NAV, INVESTEDVALUE, CURRENTVALUE, TOTALRETURN,
            CURRENTRETURNSPERCENTAGE, AVERAGEPRICE, CREATEDAT, OVERALL_XIRR, 
            FOLIO_XIRR

        ) VALUES (
            :pan, :amc, :amc_code, :isin, :scheme_name, 
            :scheme_code, :unit,:folio_number, :broker_code, 
            :is_demate, :rta_code, :assets_type,:fund_type, 
            :kyc_status,  TO_DATE(:last_trxn_date, 'DD-MON-YYYY'), TO_DATE(:last_nav_date, 'DD-MON-YYYY'), 
            :nav, :invested_value,:current_value, :total_return, :current_returns_percentage,
            :average_price,  TO_DATE(:created_at, 'DD-MON-YYYY'), :overall_xirr, :folio_xirr
        )
        """
        
        executeMany(oracle_conn, insert_query, insert_binds)
        logger.info(f"Inserted {len(insert_binds)} records into Tbl_MF_SMALLCASE_DATA")

    else:
        logger.info("No data found in Tbl_Mf_Smallcase_Data")

# Without procedure 
def _transferTransactionData(sql_conn, oracle_conn):
        # Get current and previous date
    today = datetime.now().date()
    yesterday = today - timedelta(days=1)
    
    query = """
    SELECT 
        *
    FROM Transaction_Details
    WHERE unit <> '0'
    AND isin IN (SELECT isin FROM Tbl_MF_SMALLCASE_DATA)
    AND CAST(CreatedAT AS DATE) IN (CAST(GETDATE() AS DATE), CAST(DATEADD(DAY, -1, GETDATE()) AS DATE))
    """
    
    logger.info("Fetching Transaction data from SQL Server")
    transaction_data = sql_conn.executeQuery(query)
    logger.info(f"Fetched {len(transaction_data)} records from Transaction_Details")
    
    if transaction_data:
        # Prepare delete binds
        delete_binds = [{'pan': row['Pan'] or ''} for row in transaction_data]
        
        # Delete existing records
        delete_query = "DELETE FROM wealthmaker.Transaction_Details WHERE pan = :pan"
        executeMany(oracle_conn, delete_query, delete_binds)
        logger.info(f"Deleted {len(delete_binds)} matching records from Transaction_Details")
        
        # Prepare insert binds
        insert_binds = [{
            'transaction_Date': row["Transaction_Date"],
            'transaction_Amount': row["Transaction_Amount"],
            'pan': row["Pan"],
            'isin': row["isin"],
            'folio_number': row["folioNumber"],
            'amc': row["AMC"],
            'amc_code': row["AMC_Code"],
            'scheme_name': row["Scheme_Name"],
            'scheme_code': row["Scheme_Code"],
            'unit': row["unit"],
            'price': row["price"],
            'transaction_mode': row["TransactionMode"],
            'BrokerCode': row["BrokerCode"],
            'createdinmfonline': row["CreatedAT"],
        } for row in transaction_data]
        
        # Insert new records
        insert_query = """
        INSERT INTO wealthmaker.Transaction_Details (
            TRANSACTION_DATE, TRANSACTION_AMOUNT, PAN, ISIN, FOLIONUMBER,
        AMC, AMC_CODE, SCHEME_NAME, SCHEME_CODE, UNIT, PRICE,
        TRANSACTIONMODE, BROKERCODE, CREATEDINMFONLINE
        ) VALUES (
            :transaction_Date, :transaction_Amount, :pan, :isin, :folio_number,
            :amc, :amc_code, :scheme_name, :scheme_code, :unit, :price, :transaction_mode, 
            :BrokerCode, :createdinmfonline
        )
        """
        
        executeMany(oracle_conn, insert_query, insert_binds)
        logger.info(f"Inserted {len(insert_binds)} records into Transaction_Details")
        
        # Process TransactionSmallCase
        _process_transaction_smallcase(oracle_conn, transaction_data)

def _process_transaction_smallcase(oracle_conn, data):
    logger.info("Processing TransactionSmallCase data")
    
    # Prepare data for procedure calls
    procedure_data = [{
        'pan': row.get('Pan', ''),
        'isin': row.get('isin', ''),
        'folioNumber': row.get('folioNumber', ''),
        'schemeCode': row.get('Scheme_Code', ''),
        'transactionDate': row.get('Transaction_Date', ''),
        'trxnDescription': '',  # Set this properly as needed
        'trxnAmount': row.get('Transaction_Amount', ''),
        'trxnUnits': row.get('unit', ''),
        'purchasePrice': row.get('price', ''),
        'transactionMode': row.get('TransactionMode', ''),
        'brocode': row.get('BrokerCode', ''),
        'amcCode': row.get('AMC_Code', '')
    } for row in data]
    
    batch_size = 1000
    total_batches = (len(procedure_data) + batch_size - 1) // batch_size  # Equivalent to Math.ceil
    
    for i in range(0, len(procedure_data), batch_size):
        batch = procedure_data[i:i + batch_size]
        
        try:
            # If your Oracle driver supports executemany for procedures
            executeMany(oracle_conn,
                """
                BEGIN
                    insert_TransactionSmallCase(
                        :pan, :isin, :folioNumber, :schemeCode, :transactionDate,
                        :trxnDescription, :trxnAmount, :trxnUnits, :purchasePrice,
                        :transactionMode, :brocode, :amcCode
                    );
                END;
                """,
                batch
            )
            logger.info(f"Processed batch {i//batch_size + 1} of {total_batches} for TransactionSmallCase")
        except Exception as e:
            logger.error(f"Error in batch {i//batch_size + 1}: {str(e)}")
            raise  # Re-raise to ensure transaction rollback if needed

def executeMany(oracle_conn, query, data, batch_size=1000):
    try:
        cursor = None
        for i in range(0, len(data), batch_size):
            batch = data[i:i + batch_size]

            # Get a fresh cursor for each batch
            cursor = oracle_conn.get_cursor()
            cursor.executemany(query, batch)
            oracle_conn.commit()
            
            if cursor:
                cursor.close()
                cursor = None

            logger.info(f"Processed batch {i//batch_size + 1}, committed {len(batch)} records")

        return len(data)

    except Exception as e:
        if cursor:
            try:
                cursor.close()
            except:
                pass
        logger.error(f"Error executing bulk operation: {str(e)}")
        raise
