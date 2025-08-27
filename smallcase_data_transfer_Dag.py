from smallcase_data_transefer.DataTransfer import _transferSmallcaseData, _transferTransactionData
from utilities.connections import OracleConnection
from utilities.sqlServer import SqlServerConnector
from utilities.email_services import EmailService
from airflow.models import Variable
from airflow.decorators import dag, task
from pendulum import timezone
from email.message import EmailMessage
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.application import MIMEApplication
import smtplib
from datetime import datetime, timedelta
import logging
import os

# Configure logging
logger = logging.getLogger(__name__)

default_args = {
    'owner': 'Purushottam_The_Great',
    'depends_on_past': False,
    'start_date': datetime(2025, 8, 19),
    'email': ['purushottam@bajajcapital.com'],  
    'email_on_failure': False, 
    'retries': 0,
}

@dag(
    dag_id='smallcase_data_transfer_pipeline_v1.0',
    default_args=default_args,
    description='Automated data transfer from SQL Server to Oracle',
    schedule_interval='0 2 * * *',
    catchup=False,
    timezone=timezone("Asia/Kolkata")
    tags=['smallcase_data_transfer'],
    concurrency=2
)
def smallcase_data_transfer_pipeline():
    
    def send_html_email(html_body, receiver_mail, subject, file_paths=None):
        try:
            if not receiver_mail or "@" not in receiver_mail:
                logger.warning(f"Email not sent: Missing or invalid email ID: {receiver_mail}")
                return "SKIPPED"  
                
            # Create multipart message
            msg = MIMEMultipart()
            msg['Subject'] = subject
            msg['From'] = 'purushottam@bajajcapital.com'
            msg['To'] = receiver_mail

            msg.attach(MIMEText(html_body, 'html'))
            
            # Add text alternative for email clients that don't support HTML
            # text_content = "Status of MFOnline Data Transfer to SanDb. Please use an email client that supports HTML to view this message."
            # msg.attach(MIMEText(text_content, 'plain'))

            if file_paths:
                if not isinstance(file_paths, list):
                    file_paths = [file_paths]
                
                for file_path in file_paths:
                    if os.path.exists(file_path):
                        try:
                            with open(file_path, 'rb') as f:
                                part = MIMEApplication(f.read(), Name=os.path.basename(file_path))
                            part['Content-Disposition'] = f'attachment; filename="{os.path.basename(file_path)}"'
                            msg.attach(part)
                            logger.info(f"Attached file: {file_path}")
                        except Exception as e:
                            logger.error(f"Failed to attach file {file_path}: {e}")
                    else:
                        logger.warning(f"File not found for attachment: {file_path}")

            with smtplib.SMTP('smtp.gmail.com', 587) as server:
                server.starttls()
                server.login('purushottam@bajajcapital.com', 'kaxucayjmgsawssd') 
                server.send_message(msg)
                logger.info(f"Email sent successfully to: {receiver_mail}")

            return "SUCCESS"

        except smtplib.SMTPAuthenticationError as e:
            logger.error(f"SMTP Authentication failed: {e}")
            return "AUTH_FAILURE"
        except Exception as e:
            logger.error(f"Email sending failed: {e}")
            return "FAILURE"

    def send_notification_email(context, success=True):
        try:
            task_instance = context['task_instance']
            dag_id = context['dag'].dag_id
            execution_date = context['execution_date']
            task_ids = list(context['dag'].task_dict.keys())

            subject = f"[{'SUCCESS' if success else 'FAILURE'}] MFOnline Data Transfer - {dag_id}"

            log_file_path = os.path.join(
                os.path.dirname(__file__),
                '..',
                'logs',
                f"dataTransferLog{execution_date.strftime('%d%m%y')}.log"
            )
            logger.info(f"Log file path for email: {log_file_path}")

            receiver_mail = "purushottam@bajajcapital.com"

            body = f"""
            <html>
            <body style="font-family: Arial, sans-serif; color: #333;">
                <h2 style="color: #2E86C1;">MFOnline Data Transfer - Pipeline Notification</h2>
                <table border="1" cellpadding="6" cellspacing="0" style="border-collapse: collapse; font-size: 14px;">
                <tr><th align="left">DAG</th><td>{dag_id}</td></tr>
                <tr><th align="left">Execution Time</th><td>{execution_date}</td></tr>
                <tr><th align="left">Status</th>
                    <td style="color:{'green' if success else 'red'}; font-weight:bold;">
                    {'SUCCESS ' if success else 'FAILURE '}
                    </td></tr>
                <tr><th align="left">Tasks Executed</th><td>{', '.join(task_ids)}</td></tr>
                </table>
                <p style="margin-top: 15px;">The detailed execution logs are attached with this email.</p>
                <p style="margin-top: 15px; font-size: 12px; color: #777;">This is an automated notification from Airflow.</p>
            </body>
            </html>
            """

            files_to_attach = [log_file_path] if os.path.exists(log_file_path) else []
            result = send_html_email(body, receiver_mail, subject, files_to_attach)

            if result != "SUCCESS":
                logger.warning(f"Email notification result: {result}")
        except Exception as e:
            logger.error(f"Notification function error: {e}")


    @task(execution_timeout=timedelta(hours=2))
    def transfer_smallcase_data():
        """Transfer smallcase data"""
        try:
            oracle_connection_id = Variable.get('sandb_conn_id')
            oracle_conn = OracleConnection(oracle_connection_id)
            with SqlServerConnector() as sql_conn:
                _transferSmallcaseData(sql_conn, oracle_conn)
                oracle_conn.commit()
                logger.info("Smallcase data transferred successfully")
        except Exception as e:
            logger.error(f"Smallcase data transfer failed: {str(e)}")
            raise

    @task(execution_timeout=timedelta(hours=2))
    def transfer_transaction_data():
        """Transfer transaction data"""
        try:
            oracle_connection_id = Variable.get('sandb_conn_id')
            oracle_conn = OracleConnection(oracle_connection_id)
            with SqlServerConnector() as sql_conn:
                _transferTransactionData(sql_conn, oracle_conn)
                oracle_conn.commit()
                logger.info("Transaction data transferred successfully")
        except Exception as e:
            logger.error(f"Transaction data transfer failed: {str(e)}")
            raise

    @task(trigger_rule="all_success")
    def success_notification(**context):
        logger.info("All data transfer tasks completed successfully!")
        send_notification_email(context, success=True)

    @task(trigger_rule="one_failed")
    def failure_notification(**context):
        logger.error("One or more data transfer tasks failed!")
        send_notification_email(context, success=False)

    smallcase_task = transfer_smallcase_data()
    transaction_task = transfer_transaction_data()
    success_task = success_notification()
    failure_task = failure_notification()
    
    # Set up concurrent execution and conditional notifications
    [smallcase_task, transaction_task] >> success_task
    [smallcase_task, transaction_task] >> failure_task

# Instantiate the DAG
smallcase_data_transfer_dag = smallcase_data_transfer_pipeline()