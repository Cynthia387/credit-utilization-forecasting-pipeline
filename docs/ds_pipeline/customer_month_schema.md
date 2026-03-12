# Customer Month Panel Schema

Table: customer_month_panel

Primary key:

customer_id + month

---

## Identifiers

customer_id  
month  
year  
month_num  

---

## Monthly Transaction Features

monthly_spend  
txn_count  
avg_ticket  
max_ticket  
active_days  
spend_per_active_day  

---

## Behavioral Structure Features

unique_categories  
top_category_share  
weekend_txn_ratio  
night_txn_ratio  
unique_states  

---

## Clustering Features

cluster_id  
cluster_limit_multiplier  

---

## Credit Utilization

credit_limit_proxy  

utilization  

utilization = monthly_spend / credit_limit_proxy

---

## Lag Features

util_lag1  
util_lag2  
util_lag3  

spend_lag1  
spend_lag3  

---

## Rolling Features

util_roll3_mean  
util_roll3_std  

spend_roll3_mean  

---

## Prediction Targets

util_lead1  
util_lead2  
util_lead3  

y_util_3m_avg