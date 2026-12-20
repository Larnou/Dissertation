import numpy as np
import pandas as pd

_ELEMENTARY_CHARGE_C = 1.602176634e-19
_CM3_TO_M3 = 1e6
_KM_S_TO_M_S = 1e3


class IonCurrentDensityModel:
    """
    Плотность ионного тока: J_* = q · n_p · V_*.

    По умолчанию считает компоненты field-aligned базиса. Для GSM достаточно
    передать GSM-скорости и имена выходных столбцов. n_p по умолчанию в см⁻³,
    V_* в км/с, результат в А/м².
    """

    def __init__(
        self,
        data: pd.DataFrame,
        *,
        density_key: str = "density",
        velocity_keys: tuple[str, str, str] = ("V_a", "V_r", "V_f"),
        output_keys: tuple[str, str, str] = ("J_a", "J_r", "J_f"),
        ion_charge_c: float = _ELEMENTARY_CHARGE_C,
        density_in_cm3: bool = True,
        velocity_in_km_s: bool = True,
    ):
        """
        Сохраняет таблицу и имена колонок для J = q n V.

        Args:
            data: таблица с плотностью и тремя компонентами скорости.
            density_key: столбец концентрации ионов.
            velocity_keys: три компоненты скорости в том же порядке, что и выход.
            output_keys: имена столбцов плотности тока.
            ion_charge_c: заряд иона, Кл.
            density_in_cm3: True, если плотность задана в см⁻³.
            velocity_in_km_s: True, если скорость задана в км/с.
        """

        self.data = data
        self.density_key = density_key
        self.velocity_keys = velocity_keys
        self.output_keys = output_keys
        self.ion_charge_c = ion_charge_c
        self.density_in_cm3 = density_in_cm3
        self.velocity_in_km_s = velocity_in_km_s

    def _density_si(self) -> np.ndarray:
        """
        Концентрация ионов в м⁻³.
        """

        density = np.asarray(self.data[self.density_key], dtype=np.float64)
        if self.density_in_cm3:
            density = density * _CM3_TO_M3
        return density

    def _velocity_si(self, key: str) -> np.ndarray:
        """
        Компонента скорости в м/с.
        """

        velocity = np.asarray(self.data[key], dtype=np.float64)
        if self.velocity_in_km_s:
            velocity = velocity * _KM_S_TO_M_S
        return velocity

    def model(self) -> pd.DataFrame:
        """
        DataFrame с колонками output_keys [А/м²], индекс совпадает с self.data.
        """

        density = self._density_si()
        first_key, second_key, third_key = self.velocity_keys
        first_out, second_out, third_out = self.output_keys

        j_first = self.ion_charge_c * density * self._velocity_si(first_key)
        j_second = self.ion_charge_c * density * self._velocity_si(second_key)
        j_third = self.ion_charge_c * density * self._velocity_si(third_key)

        return pd.DataFrame(
            {
                first_out: j_first,
                second_out: j_second,
                third_out: j_third,
            },
            index=self.data.index,
        )
