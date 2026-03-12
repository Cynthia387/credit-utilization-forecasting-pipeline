# Feature Engineering Plan

## Step 1 Transaction Cleaning

- parse timestamp
- extract date features
- remove invalid transactions

---

## Step 2 Customer-Month Aggregation

Aggregate transactions by:

customer_id × month

Compute:

- monthly_spend
- txn_count
- avg_ticket
- active_days

---

## Step 3 Customer Clustering

Compute historical behavioral features:

- average monthly spend
- average transaction count
- category diversity
- spending volatility

Apply clustering:

K-Means / hierarchical clustering

Assign:

cluster_id

---

## Step 4 Credit Limit Proxy

Compute:

limit_i = P95(monthly_spend_i)

Apply cluster multiplier:

credit_limit_proxy_i = limit_i × cluster_multiplier

---

## Step 5 Utilization Calculation

utilization_t = monthly_spend_t / credit_limit_proxy_i

---

## Step 6 Time-Series Features

Lag features:

util_lag1  
util_lag2  
util_lag3  

Rolling features:

util_roll3_mean  
util_roll3_std  

spend_roll3_mean  

---

## Step 7 Prediction Labels

Create future utilization:

util_lead1  
util_lead2  
util_lead3  

Target:

y_util_3m_avg