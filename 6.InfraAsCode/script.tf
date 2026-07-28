# Provisiona o Glue Job que roda o ETL do item 1 (1.ETL/script.py),
# conforme os parametros pedidos no enunciado do teste (item 6).

terraform {
  required_version = ">= 1.5"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

variable "aws_region" {
  description = "Regiao AWS onde os recursos serao criados"
  type        = string
  default     = "us-east-1"
}

# Sem default: precisa ser passado na hora do apply (-var ou tfvars),
# pois depende de uma role ja criada na conta AWS de destino - o
# Terraform nao cria a role aqui para nao assumir permissoes de IAM que
# nao foram pedidas no enunciado.
variable "glue_job_role_arn" {
  description = "ARN da IAM role que o Glue Job assume em execucao"
  type        = string
}

variable "script_s3_path" {
  description = "Caminho no S3 do script.py desenvolvido no item 1 (ETL)"
  type        = string
  default     = "s3://bucket-scripts/1.ETL/script.py"
}

resource "aws_glue_job" "etl_clientes" {
  name     = "etl-clientes-job"
  role_arn = var.glue_job_role_arn

  # Parametros exigidos no enunciado do item 6:
  glue_version      = "5.0"  # Versao do Glue
  worker_type       = "G.1X" # Tipo de maquina
  number_of_workers = 10     # Workers

  command {
    name            = "glueetl" # job de ETL Spark (nao "pythonshell")
    script_location = var.script_s3_path
    python_version  = "3"
  }

  default_arguments = {
    "--job-language" = "python"
  }

  # Tag exigida no enunciado: Nome=projeto, Valor=teste_eng_dados
  tags = {
    projeto = "teste_eng_dados"
  }
}

# Facilita referenciar o nome do job criado (ex.: em um Glue Trigger
# definido em outro modulo) sem precisar repetir a string literal.
output "glue_job_name" {
  value = aws_glue_job.etl_clientes.name
}
