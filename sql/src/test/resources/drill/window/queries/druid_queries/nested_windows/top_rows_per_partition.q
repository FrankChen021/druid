select
countryName, cityName, channel, added,
sum(added) over (partition by countryName) as total
from (
  select
  countryName, cityName, channel, added,
  row_number() over (partition by countryName order by added desc, cityName, channel) as rn
  from wikipedia
  where countryName in ('Guatemala', 'Austria')
  group by countryName, cityName, channel, added
)
where rn <= 2
